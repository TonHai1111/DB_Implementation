//! The table: a folder with the description of a table in it, and rows.
//!
//! [`Table::create`] makes a table on a folder from a [`Description`],
//! [`Table::close`] closes it, and [`Table::open`] opens the table of a
//! folder as it was closed. [`Table::insert`] and
//! [`Table::insert_rows`] insert rows, [`Table::rows_of`] reads a
//! projection back whole, and [`Table::select`] answers a [`Query`]: the
//! rows of one projection whose indexed value is in a range and that pass
//! the conditions of the query, with the columns the query names.
//! [`Table::delete_rows`] deletes rows by their
//! row numbers, and [`Table::delete`] the rows a [`Query`] selects.
//! [`Table::aggregate`] computes a list of [`Aggregate`] over the rows a
//! [`Query`] selects: how many there are, and the sum, the lowest, the
//! highest and the average of a column.
//!
//! # The folder
//!
//! A table is one folder with these files:
//!
//! - `table-description`: the description the table was made with. The
//!   module `description_file` has its format. `create` writes it, under
//!   the temporary name `table-description.tmp` first, and it is never
//!   changed after that.
//! - `lock`: the lock file. It is empty.
//! - `columns-000001`, `columns-000002` and so on: the column files, one
//!   for each bucket of a projection that was full. The number has six
//!   digits and goes up by one for every file of the table, whichever
//!   projection it belongs to. The engine has the format, and the module
//!   `projection_rows` says what a file holds. While a file is written it
//!   has its name with `.tmp` at the end.
//! - `table-list`: the table's list, the state of the table at its last
//!   save point. The module `table_list` has its format. A save point
//!   writes it, under the temporary name `table-list.tmp` first. A table
//!   that never made a save point has none.
//! - `deleted-rows`: the row numbers of the deleted rows of the table at
//!   its last save point. The module `deleted_rows` has its format. A
//!   save point writes it, under the temporary name `deleted-rows.tmp`
//!   first, before it writes the table's list. A table that never made a
//!   save point has none.
//! - `log`: the log of the table, with every row that was inserted and
//!   every delete of a row since the last save point. It is a log of the
//!   engine with `u64` keys, and the module `row_bytes` says what a record
//!   holds. `create` makes it, and so does an `open` that finds none.
//!
//! `create` makes a table only in a folder that is empty or not there yet:
//! a folder with a table, or with any other file or folder in it, is
//! refused, and nothing in it is changed. `open` opens only a table that
//! is there: a folder that is missing, and one with no file
//! `table-description`, is refused with [`Error::NoTable`], and nothing is
//! created.
//!
//! # The rows
//!
//! A row that is inserted gets a row number: the first row of a table gets
//! 1, and every row one more than the row before it. The row goes into
//! every projection of the table: each projection takes its own columns of
//! the row and keeps them in the open bucket that owns the row's indexed
//! value, and writes a bucket that is full into the folder as one column
//! file. The module `projection_rows` has the details.
//!
//! # Deleted rows
//!
//! A delete puts the row number of the row onto the table's list of
//! deleted rows, and changes nothing else: no column file, no open bucket
//! and no entry of an index. The table keeps the list in memory, whole,
//! and [`Table::select`] and [`Table::rows_of`] leave the rows on it out,
//! in every projection, whether a row is in a column file or in an open
//! bucket. The list only grows. A row number is never given a second
//! time: a row that is inserted after a delete gets a new one, also when
//! its values equal those of a deleted row. [`Counts::deleted_rows`] says
//! how many rows are deleted.
//!
//! # The log
//!
//! The rows of the open buckets are in memory only, so every row is also
//! written to the log of the table, the file `log`, whole: one record
//! with the row number and the values of all columns. [`Table::insert`]
//! adds the record before the row goes into any projection and before it
//! returns, and [`Table::insert_rows`] adds the records of all its rows
//! with one write. With [`Options::sync_writes`] the log is forced to
//! disk before the insert returns.
//!
//! The list of deleted rows is in memory too, so every delete is also
//! written to the log before it is confirmed: one delete record for each
//! deleted row, with the row number as its key. [`Table::delete_rows`]
//! and [`Table::delete`] add the records of all rows of one call with
//! one write, and with [`Options::sync_writes`] the log is forced to disk
//! before the call returns. A call that deletes nothing writes nothing.
//!
//! So a table that is dropped without a close, or whose program crashes,
//! loses no row whose insert returned and no delete that returned: the
//! next open puts the rows and the deletes of the log back. A row is one record, and a record that is cut short or
//! damaged is left out whole, so after a crash a row is in every
//! projection or in none.
//!
//! # A save point, a close and an open
//!
//! Nothing in a column file says which projection it belongs to. A save
//! point writes every open bucket that holds rows as a column file,
//! forces the column files written since the last save point to disk,
//! writes the row numbers of the deleted rows as the file `deleted-rows`,
//! and then writes the table's list: the next row number, the number of the
//! next column file, and for every projection its column files with their
//! ranges of indexed values and the starts of its open buckets. The list
//! is forced to disk, and the folder after it. Every row is in a column
//! file of every projection then, and every delete in the file
//! `deleted-rows`, so the log is started again, empty. The file of the
//! deleted rows is written before the list: a crash between the two
//! leaves the log as it was, and the deletes of the log are put onto the
//! rows of the file again, which changes nothing.
//!
//! [`Table::close`] makes a save point. The table makes one by itself
//! when the log has grown large: an insert or a delete whose write takes
//! the log past [`Options::max_log_bytes`] makes one before it returns. And
//! [`Table::open_with`] makes one with [`Options::sync_writes`] when the
//! log held records, which may never have reached the disk.
//!
//! [`Table::open`] reads the list and has the table as it was at its last
//! save point: every row, in every projection, with its row number; empty
//! open buckets with the same starts; and the next row number and file
//! number where they were. It reads no column file for that. A folder
//! with a description and no list is an empty table. It reads the file
//! `deleted-rows` for the deleted rows of that save point; a folder
//! without the file has none. Then it puts every delete of the log onto
//! the list of deleted rows, and every
//! row of the log into every projection, with the row number of its
//! record, as an insert does, and the next row gets a number one above the
//! highest there is. A damaged or half-written end of the log is left out
//! and cut off, as the log of the engine does it. A record with a row
//! number below the next row number of the list is left out too: a crash
//! between the writing of the list and the emptying of the log leaves
//! such records, and their rows are in the column files of the list. The
//! next row number is also above every deleted row number, so that no
//! row ever gets the number of a deleted row.
//!
//! Every file but the log is written under a temporary name first and
//! renamed, so a crash never leaves a half-written file under a real
//! name. What a crash can leave, `open` removes, after it has found the
//! folder sound: a file with a temporary name, `table-list.tmp`,
//! `deleted-rows.tmp`, `table-description.tmp` or the name of a column file with `.tmp` at
//! the end; and a column file that the list does not name, which was
//! written after the last save point: its rows are in the log, which
//! holds every row since that save point, and come back from there. Only
//! regular files with exactly such a name are removed: any other file,
//! and every folder, stays.
//!
//! `open` fails, and changes nothing in the folder, when the list cannot
//! be used, with [`Error::TableList`], when the list names a column file
//! that is not in the folder, with [`Error::MissingColumnFile`], which
//! names the file, when the file of the deleted rows cannot be used, with
//! a wrong marker, an unknown version, a wrong checksum, a cut end or row
//! numbers that are not in ascending order, with [`Error::DeletedRows`],
//! when the log cannot be used, with a wrong marker, an
//! unknown version or another key type than `u64`, with [`Error::Log`],
//! and when a put record of the log is not a row of the table's description,
//! with [`Error::LogRecord`], which names the row number.
//!
//! # Several threads
//!
//! Every function of a table takes `&self`, so a table can be shared
//! between threads. The state of the table, its rows and its numbers, is
//! behind one lock: one function runs at a time, and the others wait. The
//! log has a lock of its own, which is only ever taken by a thread that
//! holds the lock of the state.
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

use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use pli_engine::{read_log, LogError, LogRecord, LogWriter};

use crate::deleted_rows::{self, read_deleted_rows, write_deleted_rows};
use crate::description_file::{self, read_description, write_description};
use crate::projection_rows::{
    column_file_name, column_file_number, is_column_file_name, Asked, ProjectionRows, SelectCounts,
};
use crate::query::Condition;
use crate::row_bytes::{delete_record, row_number_of, row_of_record, row_record};
use crate::table_list::{self, read_table_list, write_table_list, TableList};
use crate::{
    Aggregate, AggregateError, Description, End, Error, LogRecordError, Options, Projection, Query,
    QueryError, RangeEnd, Row, RowError, Value,
};

/// The name of the lock file in the table's folder.
const LOCK_FILE_NAME: &str = "lock";

/// The name of the log file in the table's folder.
const LOG_FILE_NAME: &str = "log";

/// What a panic says when a thread finds the lock of the table's state
/// poisoned: another thread panicked while it held it.
const LOCK_POISONED: &str = "a thread panicked while it held the lock of the table";

/// Counts of a table, from [`Table::counts`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Counts {
    /// The column files of the table on disk now, of all its projections.
    pub column_files: u64,
    /// The column files [`Table::select`] and [`Table::aggregate`] opened
    /// since the table was opened. A file counts once for every query
    /// that opened it.
    pub files_read_by_select: u64,
    /// The bytes [`Table::select`] and [`Table::aggregate`] read from the
    /// column files they opened, since the table was opened: of each file its header and directory,
    /// and the parts that were read.
    pub column_bytes_read_by_select: u64,
    /// The rows that [`Table::open`] put back from the log when this table
    /// was opened: the rows that were inserted after the last save point
    /// of the table before. It is 0 for a table that was closed, and for
    /// one that was just made.
    pub rows_from_log: u64,
    /// The rows of the table that are deleted: the row numbers on its
    /// list of deleted rows.
    pub deleted_rows: u64,
}

/// A table that is open on a folder. See the top of this module.
#[derive(Debug)]
pub struct Table {
    description: Description,
    folder: PathBuf,
    /// For every column of the table, whether it is the indexed column of
    /// its projection.
    indexed: Vec<bool>,
    /// The state of the table, behind the one lock.
    state: Mutex<State>,
    /// The log of the table. Its lock is taken only while the lock of the
    /// state is held.
    log: Mutex<Log>,
    /// The size of the log past which an insert or a delete makes a save
    /// point.
    max_log_bytes: u64,
    /// Whether an insert or a delete forces the log to disk before it
    /// returns.
    sync_writes: bool,
    /// The rows that `open` put back from the log.
    rows_from_log: u64,
    /// The lock file of the folder. The table holds the lock on it for as
    /// long as it has the file.
    _lock: File,
}

/// The log of a table that is open.
#[derive(Debug)]
struct Log {
    /// The writer of the file `log`.
    writer: LogWriter<u64>,
    /// Whether a forcing of the log to disk failed. No row and no delete
    /// is taken after that: the log on disk may have a hole where the
    /// record of that write is, and a record behind a hole would be lost
    /// with it.
    not_forced: bool,
    /// Makes the next forcing of the log to disk fail.
    #[cfg(test)]
    fail_next_sync: bool,
    /// The times the log was written to for an insert or a delete.
    #[cfg(test)]
    writes: u64,
    /// The times the log was forced to disk for an insert or a delete.
    #[cfg(test)]
    forcings: u64,
}

impl Log {
    fn new(writer: LogWriter<u64>) -> Log {
        Log {
            writer,
            not_forced: false,
            #[cfg(test)]
            fail_next_sync: false,
            #[cfg(test)]
            writes: 0,
            #[cfg(test)]
            forcings: 0,
        }
    }

    /// Adds `records` to the end of the log with one write to the file.
    fn append(&mut self, records: &[LogRecord<u64>]) -> io::Result<()> {
        self.writer.append(records)?;
        #[cfg(test)]
        {
            self.writes += 1;
        }
        Ok(())
    }

    /// Forces the log to disk.
    fn sync(&mut self) -> io::Result<()> {
        #[cfg(test)]
        {
            if std::mem::take(&mut self.fail_next_sync) {
                return Err(io::Error::other(
                    "the test made the forcing of the log fail",
                ));
            }
            self.forcings += 1;
        }
        self.writer.sync()
    }
}

/// A query that was checked against the description of a table.
struct Checked<'a> {
    /// The place of the projection the query is on.
    projection: usize,
    /// The positions in that projection of the columns of the answer.
    wanted: Vec<usize>,
    /// The conditions of the query, each with the position of its column
    /// in that projection.
    conditions: Vec<(usize, &'a Condition)>,
}

/// What changes in a table that is open.
#[derive(Debug, Clone)]
struct State {
    /// The row number of the next row.
    next_row: u64,
    /// The number of the next column file.
    next_file: u64,
    /// The rows of every projection, in the order of the description.
    projections: Vec<ProjectionRows>,
    /// The number the next column file had at the last save point: the
    /// column files with a number below it were forced to disk.
    next_file_at_save_point: u64,
    /// What `select` has read since the table was opened.
    select_counts: SelectCounts,
    /// The row numbers of the deleted rows. It only grows.
    deleted: BTreeSet<u64>,
}

impl State {
    /// Writes every open bucket that is full as a column file.
    fn write_full(&mut self, folder: &Path) -> Result<(), Error> {
        for projection in &mut self.projections {
            projection.write_full(folder, &mut self.next_file)?;
        }
        Ok(())
    }

    /// The table's list of this state.
    fn list(&self) -> TableList {
        TableList {
            next_row: self.next_row,
            next_file: self.next_file,
            projections: self.projections.iter().map(ProjectionRows::list).collect(),
        }
    }

    /// A save point: see the top of this module. `log` is the log of the
    /// table, which is started again, empty, when everything else is
    /// done.
    fn save_point(&mut self, folder: &Path, log: &mut LogWriter<u64>) -> Result<(), Error> {
        for projection in &mut self.projections {
            projection.write_open(folder, &mut self.next_file)?;
        }
        let files = self.projections.iter().flat_map(ProjectionRows::files);
        for &number in files.filter(|&&number| number >= self.next_file_at_save_point) {
            // Opened for writing: Windows forces a file to disk only then.
            let path = folder.join(column_file_name(number));
            OpenOptions::new().write(true).open(path)?.sync_all()?;
        }
        // Before the list: see the top of this module.
        write_deleted_rows(folder, &self.deleted)?;
        write_table_list(folder, &self.list())?;
        sync_folder(folder)?;
        self.next_file_at_save_point = self.next_file;
        // Every row of the log is in a column file of the list now, and
        // every delete in the file of the deleted rows.
        log.clear()?;
        Ok(())
    }

    /// The number of rows that fills the open bucket with the least room,
    /// of all projections: fewer rows than this fill no bucket.
    fn room(&self) -> usize {
        let projections = self.projections.iter();
        projections.map(ProjectionRows::room).min().unwrap_or(0)
    }

    /// Inserts a row that was checked: into every projection first, and
    /// then the buckets it filled are written. Returns its row number.
    fn insert(&mut self, folder: &Path, values: &[Value]) -> Result<u64, Error> {
        let row_number = self.next_row;
        self.put(folder, row_number, values)?;
        Ok(row_number)
    }

    /// Puts a row that was checked into every projection, with the row
    /// number `row_number`, and then writes the buckets it filled. The
    /// next row number is above `row_number` after it.
    fn put(&mut self, folder: &Path, row_number: u64, values: &[Value]) -> Result<(), Error> {
        for projection in &mut self.projections {
            projection.add(row_number, values);
        }
        self.next_row = self.next_row.max(row_number.saturating_add(1));
        self.write_full(folder)
    }
}

impl Table {
    /// Makes a table with the description `description` on `folder`, with
    /// the default [`Options`], and opens it. The folder is made when it
    /// is missing, and so are the folders above it. The folder is forced
    /// to disk, and so is the folder above every folder that was made, so
    /// that a power cut does not take the new table; on Windows a folder
    /// cannot be forced to disk, and this is left out.
    ///
    /// Fails with [`Error::TableExists`] on a folder that already holds a
    /// table, and with [`Error::FolderNotEmpty`] on a folder that holds
    /// anything else. Nothing is changed then.
    pub fn create(folder: impl AsRef<Path>, description: Description) -> Result<Table, Error> {
        Table::create_with(folder, description, Options::default())
    }

    /// Makes a table as [`Table::create`] does, with the settings
    /// `options`. The settings are not written into the folder: they hold
    /// for this table until it is closed.
    ///
    /// Fails with [`Error::ZeroBucketRows`],
    /// [`Error::ZeroMaxOpenBuckets`] or [`Error::ZeroMaxLogBytes`] when
    /// one of these settings is 0, before anything is read or changed.
    pub fn create_with(
        folder: impl AsRef<Path>,
        description: Description,
        options: Options,
    ) -> Result<Table, Error> {
        check_options(&options)?;
        let folder = folder.as_ref();
        // The folders that are created here: `folder` and those above it.
        let mut created: Vec<&Path> = Vec::new();
        match fs::read_dir(folder) {
            Ok(entries) => check_empty(entries, false)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                created = folder
                    .ancestors()
                    .take_while(|path| !path.as_os_str().is_empty() && !path.exists())
                    .collect();
                fs::create_dir_all(folder)?;
            }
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
        let log = LogWriter::open(folder.join(LOG_FILE_NAME))?;
        sync_folder(folder)?;
        // The name of a folder that was created is in the folder above
        // it: without this a power cut could take the whole table.
        for path in created {
            sync_folder(folder_above(path))?;
        }
        Ok(Table::new(folder, description, &options, lock, None, log))
    }

    /// Opens the table in `folder`, with the default [`Options`].
    ///
    /// The table has every row whose insert returned, in every
    /// projection, with its row number, and every delete that returned,
    /// whether the table before was closed, dropped, or its program
    /// crashed.
    ///
    /// First the table is made as it was at its last save point: its open
    /// buckets have the starts they had, and the next row and the next
    /// column file get the numbers they would have got. The table's list,
    /// which the save point wrote, says all of it, and no column file is
    /// read. A table that never made a save point is empty, and its first
    /// row gets the row number 1.
    ///
    /// What a crash can leave in the folder is removed: a file with a
    /// temporary name, which is `table-list.tmp`, `deleted-rows.tmp`,
    /// `table-description.tmp` or the name of a column file with `.tmp` at the end, and a column
    /// file that the list does not name. A file with any other name
    /// stays, and so does every folder.
    ///
    /// Then every row of the log, the file `log`, is put into every
    /// projection, with the row number of its record, and the next row
    /// number is one above the highest there is. Buckets that fill are
    /// written as column files, as an insert writes them. A damaged or
    /// half-written end of the log is left out and cut off, and a record
    /// with a row number below the next row number of the list is left
    /// out: its row is in the column files of the list.
    /// [`Counts::rows_from_log`] says how many rows were put back.
    ///
    /// The deleted rows are those of the file `deleted-rows`, which the
    /// last save point wrote, and those of the delete records of the log.
    /// A folder without the file has no deleted rows at its save point.
    /// The next row number is above every deleted row number.
    /// The log
    /// is not emptied: the next save point does that. Only with
    /// [`Options::sync_writes`] and a log that holds records does the open
    /// make that save point itself: see [`Table::open_with`].
    ///
    /// Fails with [`Error::NoTable`] on a folder that is missing or holds
    /// no table, and creates nothing. Fails with [`Error::InUse`] when a
    /// table is open on the folder, with [`Error::DescriptionFile`] when
    /// the description of the table cannot be used, with
    /// [`Error::TableList`] when the table's list cannot be used or does
    /// not fit the description, and with [`Error::MissingColumnFile`],
    /// which names the file, when the list names a column file that is not
    /// in the folder. Fails with [`Error::DeletedRows`] when the file
    /// `deleted-rows` cannot be used: its marker is wrong, its version is
    /// unknown, its checksum does not fit, its end is cut off, or its row
    /// numbers are not in ascending order. Fails with [`Error::Log`] when
    /// the log cannot be
    /// used: its marker is wrong, its version is unknown, or it holds keys
    /// of another key type than `u64`. Fails with [`Error::LogRecord`],
    /// which names the row number, when a put record of the log is not a
    /// row of the table's description. Nothing in the folder is changed then.
    pub fn open(folder: impl AsRef<Path>) -> Result<Table, Error> {
        Table::open_with(folder, Options::default())
    }

    /// Opens the table in `folder` as [`Table::open`] does, with the
    /// settings `options`.
    ///
    /// Fails with [`Error::ZeroBucketRows`],
    /// [`Error::ZeroMaxOpenBuckets`] or [`Error::ZeroMaxLogBytes`] when
    /// one of these settings is 0, before anything is read or changed.
    ///
    /// With [`Options::sync_writes`] the folder is forced to disk, which
    /// makes the name of the log file last. And when the log held
    /// records, the open makes a save point after it put their rows and
    /// deletes back and before the table takes a row or a delete: the records of the table before
    /// may never have reached the disk, a forcing of the log now does not
    /// say that they have, and a new record behind them would be lost
    /// with them. After the save point the rows are in column files that
    /// were forced to disk, and the log is empty.
    pub fn open_with(folder: impl AsRef<Path>, options: Options) -> Result<Table, Error> {
        check_options(&options)?;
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
        let list = read_table_list(folder, &description)?;
        // The numbers of the column files the list names, in ascending
        // order.
        let mut named: Vec<u64> = list
            .iter()
            .flat_map(|list| &list.projections)
            .flat_map(|projection| projection.file_numbers())
            .collect();
        named.sort_unstable();
        for &number in &named {
            let name = column_file_name(number);
            let is_there = match fs::metadata(folder.join(&name)) {
                Ok(metadata) => metadata.is_file(),
                Err(error) if error.kind() == io::ErrorKind::NotFound => false,
                Err(error) => return Err(Error::Io(error)),
            };
            if !is_there {
                return Err(Error::MissingColumnFile(name));
            }
        }
        // The deleted rows of the last save point. The deletes of the log
        // are added to them below.
        let mut deleted = read_deleted_rows(folder)?;
        // The rows of the log, each with its row number, in the order of
        // the log. A folder with no log has none.
        let log_path = folder.join(LOG_FILE_NAME);
        let records = match read_log::<u64>(&log_path) {
            Ok(contents) => contents.records,
            Err(LogError::Io(error)) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error.into()),
        };
        let indexed = indexed_columns(&description);
        let mut logged = Vec::with_capacity(records.len());
        for record in &records {
            let row = row_number_of(record);
            let values = row_of_record(&description, record)
                .and_then(|values| {
                    if let Some(values) = &values {
                        check_row(&description, &indexed, values).map_err(LogRecordError::Row)?;
                    }
                    Ok(values)
                })
                .map_err(|error| Error::LogRecord { row, error })?;
            match values {
                Some(values) => logged.push((row, values)),
                // A delete. One that is in the file already changes
                // nothing.
                None => {
                    deleted.insert(row);
                }
            }
        }
        // The folder is sound. Only now is anything in it changed.
        remove_leftover_files(folder, &named)?;
        // This cuts a damaged end off the log, and makes a log when there
        // is none.
        let log = LogWriter::open(&log_path)?;
        if options.sync_writes {
            // The name of the log file must be on disk before a row in it
            // is confirmed. An earlier open without the option may have
            // made the log, so this is done at every open.
            sync_folder(folder)?;
        }
        let mut table = Table::new(folder, description, &options, lock, list, log);
        let state = table.state.get_mut().expect(LOCK_POISONED);
        // A row below the next row number of the list is in the column
        // files of the list: the log was not emptied after that save
        // point.
        let saved = state.next_row;
        for (row, values) in logged.iter().filter(|(row, _)| *row >= saved) {
            state.put(folder, *row, values)?;
            table.rows_from_log += 1;
        }
        // No row gets the number of a deleted row. Without this a power
        // cut could give one: the file of the deleted rows is forced to
        // disk, and without `sync_writes` the rows of the log before it
        // are not, so the file can name rows that are lost.
        if let Some(&highest) = deleted.last() {
            state.next_row = state.next_row.max(highest.saturating_add(1));
        }
        state.deleted = deleted;
        if options.sync_writes && !records.is_empty() {
            // The records of the table before may not be on disk, and
            // forcing the log now does not say that they are. After the
            // save point nothing depends on them.
            let log = table.log.get_mut().expect(LOCK_POISONED);
            state.save_point(folder, &mut log.writer)?;
        }
        Ok(table)
    }

    /// A table on `folder`, whose lock is held through `lock`, as `list`
    /// says it was at its last save point, and empty with no list. The
    /// list was read with `description`. The kind of every projection is
    /// chosen here, from the description. `log` is the open log of the
    /// table: its rows are not put into the table here, and the table
    /// has no deleted rows yet.
    fn new(
        folder: &Path,
        description: Description,
        options: &Options,
        lock: File,
        list: Option<TableList>,
        log: LogWriter<u64>,
    ) -> Table {
        let (next_row, next_file, of_projections) = match list {
            Some(list) => (
                list.next_row,
                list.next_file,
                list.projections.into_iter().map(Some).collect(),
            ),
            None => (1, 1, vec![None; description.projections().len()]),
        };
        let projections: Vec<ProjectionRows> = description
            .projections()
            .iter()
            .zip(of_projections)
            .map(|(projection, list)| match list {
                Some(list) => ProjectionRows::from_list(&description, projection, options, list),
                None => ProjectionRows::new(&description, projection, options),
            })
            .collect();
        let indexed = indexed_columns(&description);
        Table {
            description,
            folder: folder.to_path_buf(),
            indexed,
            state: Mutex::new(State {
                next_row,
                next_file,
                projections,
                next_file_at_save_point: next_file,
                select_counts: SelectCounts::default(),
                deleted: BTreeSet::new(),
            }),
            log: Mutex::new(Log::new(log)),
            max_log_bytes: options.max_log_bytes,
            sync_writes: options.sync_writes,
            rows_from_log: 0,
            _lock: lock,
        }
    }

    /// Inserts one row. `values` are the values of the row, one for each
    /// column of the table, in the order of the columns of the
    /// description. Returns the row number of the row: the first row of a
    /// table gets 1, and every row one more than the row before it.
    ///
    /// The row goes into every projection of the table. An indexed `float`
    /// of `-0.0` is kept as `0.0`; a `float` that is not indexed keeps its
    /// bits.
    ///
    /// A row is refused with [`Error::Row`], which names the column and
    /// says what is wrong, and the table is unchanged: when it has another
    /// number of values than the table has columns; when a value has
    /// another type than its column; when the value of an indexed column
    /// is [`Value::Missing`]; and when a [`Value::Float`] is "not a
    /// number". A column that is not indexed takes [`Value::Missing`].
    ///
    /// The row is added to the log of the table, as one record, before it
    /// goes into any projection and before this returns, and with
    /// [`Options::sync_writes`] the log is forced to disk too. So a table
    /// that is dropped or whose program crashes after this returned has
    /// the row when it is opened again. When the write took the log past
    /// [`Options::max_log_bytes`], a save point is made before this
    /// returns.
    ///
    /// Fails with [`Error::Io`] when the record cannot be added to the
    /// log: the table is unchanged then. Fails with [`Error::Io`] when a
    /// bucket the row filled cannot be written as a column file, or when
    /// the save point cannot be made. The row is in the table then, in
    /// every projection, with the next row number, and in the log, and
    /// the bucket stays in memory: the next insert writes it before it
    /// does anything else, and fails, with the table unchanged, when it
    /// still cannot.
    ///
    /// With [`Options::sync_writes`], fails with [`Error::Io`] when the
    /// log cannot be forced to disk. The row is in the table and in the
    /// log then, and nobody knows whether it is on the disk. The table
    /// takes no more rows after that: every later insert fails with
    /// [`Error::LogNotForced`] and changes nothing, until the table is
    /// opened again.
    pub fn insert(&self, values: &[Value]) -> Result<u64, Error> {
        self.check_row(values).map_err(Error::Row)?;
        let mut state = self.state();
        let mut log = self.log();
        if log.not_forced {
            return Err(Error::LogNotForced);
        }
        state.write_full(&self.folder)?;
        log.append(&[row_record(state.next_row, values)])?;
        // The record is in the log, so the row goes into the table too,
        // whether the log could be forced to disk or not: the table in
        // memory and the log must say the same.
        let forced = self.force_log(&mut log);
        let inserted = state.insert(&self.folder, values);
        forced?;
        let row_number = inserted?;
        self.save_point_when_the_log_is_large(&mut state, &mut log)?;
        Ok(row_number)
    }

    /// Forces the log to disk for the records that were just added to it,
    /// when the table was opened with [`Options::sync_writes`]. Does
    /// nothing without it. After a forcing that failed the table takes no
    /// more rows and no more deletes.
    fn force_log(&self, log: &mut Log) -> io::Result<()> {
        if !self.sync_writes {
            return Ok(());
        }
        let forced = log.sync();
        log.not_forced = forced.is_err();
        forced
    }

    /// Makes a save point when the log is larger than
    /// [`Options::max_log_bytes`].
    fn save_point_when_the_log_is_large(
        &self,
        state: &mut State,
        log: &mut Log,
    ) -> Result<(), Error> {
        if log.writer.file_len() > self.max_log_bytes {
            state.save_point(&self.folder, &mut log.writer)?;
        }
        Ok(())
    }

    /// Inserts a list of rows, each as [`Table::insert`] inserts one, in
    /// the order of the list. Returns the row numbers it gave, in that
    /// order.
    ///
    /// Every row is checked before the first is inserted, so all rows are
    /// inserted or none: a row that `insert` would refuse is refused with
    /// [`Error::RowOfList`], which also says which row of the list it is,
    /// 1 for the first, and the table is unchanged. When several rows are
    /// wrong, the error is that of the first of them.
    ///
    /// The records of all rows of the list are added to the log of the
    /// table with one write, before the first row goes into a projection
    /// of the table and before this returns, and with
    /// [`Options::sync_writes`] the log is forced to disk once. When the
    /// write took the log past [`Options::max_log_bytes`], a save point is
    /// made before this returns.
    ///
    /// Fails with [`Error::Io`] when a bucket cannot be written as a
    /// column file, or when the records cannot be added to the log. All or
    /// none holds then too: no row of the list is in the table or in the
    /// log, the column files that were written for the list are removed,
    /// and the next row gets the row number it would have got before the
    /// call. So the same list can be inserted again.
    ///
    /// Fails with [`Error::Io`] when the save point cannot be made, and,
    /// with [`Options::sync_writes`], when the log cannot be forced to
    /// disk. Every row of the list is in the table and in the log then,
    /// and after a forcing that failed the table takes no more rows, as
    /// [`Table::insert`] says.
    pub fn insert_rows(&self, rows: &[Vec<Value>]) -> Result<Vec<u64>, Error> {
        for (at, values) in rows.iter().enumerate() {
            self.check_row(values)
                .map_err(|error| Error::RowOfList { row: at + 1, error })?;
        }
        let mut state = self.state();
        let mut log = self.log();
        if log.not_forced {
            return Err(Error::LogNotForced);
        }
        state.write_full(&self.folder)?;
        // The records of the rows, with the row numbers they get.
        let records: Vec<_> = (state.next_row..)
            .zip(rows)
            .map(|(row_number, values)| row_record(row_number, values))
            .collect();
        let row_numbers = if rows.len() < state.room() {
            // The list fills no bucket, so no file is written, and after
            // the write to the log nothing can fail.
            log.append(&records)?;
            let inserted: Result<Vec<u64>, Error> = rows
                .iter()
                .map(|values| state.insert(&self.folder, values))
                .collect();
            inserted?
        } else {
            self.insert_rows_with_files(&mut state, &mut log, rows, &records)?
        };
        // The records are in the log and the rows are in the table.
        self.force_log(&mut log)?;
        self.save_point_when_the_log_is_large(&mut state, &mut log)?;
        Ok(row_numbers)
    }

    /// Inserts a list of rows that can fill a bucket, with all rows or
    /// none, and adds `records`, the records of the rows, to the log.
    ///
    /// The list goes into a copy of the state first, which writes the
    /// column files. Then the records are added to the log, and only then
    /// does the copy take the place of the state. So the column files are
    /// written before the log is: a write to the log cannot be taken
    /// back, and a write of a column file can. When the program stops in
    /// between, the column files are in no list, and the next open
    /// removes them.
    fn insert_rows_with_files(
        &self,
        state: &mut State,
        log: &mut Log,
        rows: &[Vec<Value>],
        records: &[LogRecord<u64>],
    ) -> Result<Vec<u64>, Error> {
        // The deleted rows play no part, and are not copied.
        let deleted = std::mem::take(&mut state.deleted);
        let mut with_the_list = state.clone();
        with_the_list.deleted = deleted;
        let inserted: Result<Vec<u64>, Error> = rows
            .iter()
            .map(|values| with_the_list.insert(&self.folder, values))
            .collect();
        let inserted = inserted.and_then(|row_numbers| {
            log.append(records)?;
            Ok(row_numbers)
        });
        match inserted {
            Ok(row_numbers) => {
                *state = with_the_list;
                Ok(row_numbers)
            }
            Err(error) => {
                // The files that were written belong to no projection of
                // the state that stays.
                let written = state.next_file..with_the_list.next_file;
                let mut all_removed = true;
                for number in written {
                    let removed = fs::remove_file(self.folder.join(column_file_name(number)));
                    all_removed &= removed.is_ok();
                }
                if !all_removed {
                    // A file that is still there keeps its number: no
                    // later file gets it. `open` removes the file.
                    state.next_file = with_the_list.next_file;
                }
                state.deleted = with_the_list.deleted;
                Err(error)
            }
        }
    }

    /// Every row of the projection with the name `projection`, from its
    /// column files and from its open buckets: the row number and the
    /// values of all columns of the projection, in their order. The rows
    /// are sorted by the indexed value, and rows with equal values by
    /// their row numbers. A row that was deleted is left out.
    ///
    /// Fails with [`Error::UnknownProjection`] when the table has no
    /// projection with this name, and with [`Error::ColumnFile`] when a
    /// column file cannot be read.
    pub fn rows_of(&self, projection: &str) -> Result<Vec<Row>, Error> {
        let at = self
            .description
            .projections()
            .iter()
            .position(|one| one.name() == projection)
            .ok_or_else(|| Error::UnknownProjection(projection.to_string()))?;
        let state = self.state();
        state.projections[at].rows(&self.folder, &state.deleted)
    }

    /// Counts of the table.
    pub fn counts(&self) -> Counts {
        let state = self.state();
        let column_files: usize = state
            .projections
            .iter()
            .map(ProjectionRows::file_count)
            .sum();
        Counts {
            column_files: column_files as u64,
            files_read_by_select: state.select_counts.files,
            column_bytes_read_by_select: state.select_counts.bytes,
            rows_from_log: self.rows_from_log,
            deleted_rows: state.deleted.len() as u64,
        }
    }

    /// The rows that `query` asks for: the rows of one projection whose
    /// indexed value is in the range of the query and that pass every
    /// condition of it, each with its row number and the values of the
    /// columns the query names, in the order it names them. A column that
    /// only a condition names is not in the answer. A query that names no columns gets all columns of
    /// the projection in their order. The rows are in the order of the
    /// indexed value, lowest first, and rows with equal values in the
    /// order of their row numbers. Rows in column files and rows in open
    /// buckets are in the answer alike. A row that was deleted is in no
    /// answer.
    ///
    /// The index of the projection gives the column files whose range of
    /// indexed values overlaps the range of the query, and no other file
    /// is opened. From a file the indexed column is read first; the
    /// columns of the conditions are read only when the file has a row in
    /// the range; the row numbers and the named columns are read only
    /// when a row of the file is in the range and passes every condition;
    /// and no other column is read. [`Table::counts`] says how many files
    /// and bytes that was. A range whose low end is above its high end
    /// gives an empty answer and reads no file.
    ///
    /// A condition is checked row by row on what the index returned: the
    /// index is asked for the range alone. The value of a row is compared
    /// with the value of the condition as the type of the column says: an
    /// `int` and a `float` by value, with `-0.0` equal to `0.0`, and a
    /// `text` by its bytes. A row whose value in the column is missing
    /// does not pass, whatever the comparison is.
    ///
    /// A query is refused with [`Error::Query`], and no file is read: when
    /// the table has no column with the name of the first column, or of a
    /// named one; when the first column is not the indexed column of a
    /// projection; when a named column is in another projection; when
    /// the value of an end of the range has another type than the indexed
    /// column, or is [`Value::Missing`] or "not a number"; and when a
    /// condition names a column the table does not have or one of another
    /// projection, or has a value of another type than its column, or one
    /// that is [`Value::Missing`] or "not a number". Fails with
    /// [`Error::ColumnFile`] when a column file cannot be read.
    pub fn select(&self, query: &Query) -> Result<Vec<Row>, Error> {
        let checked = self.check_query(query).map_err(Error::Query)?;
        let mut state = self.state();
        let State {
            projections,
            select_counts,
            deleted,
            ..
        } = &mut *state;
        let asked = Asked {
            low: &query.low,
            high: &query.high,
            conditions: &checked.conditions,
            wanted: &checked.wanted,
        };
        projections[checked.projection].select(&self.folder, &asked, deleted, select_counts)
    }

    /// Computes `aggregates` over the rows that `query` selects: the rows
    /// of one projection whose indexed value is in the range of the query
    /// and that pass every condition of it, as [`Table::select`] finds
    /// them, without the deleted rows. Returns one value for each
    /// [`Aggregate`], in the order of the list. The module of
    /// [`Aggregate`] says what each gives: a row with no value in a
    /// column is left out of what is computed of that column; a count is
    /// an `Int`, and 0 over no row; and a sum, a lowest, a highest and an
    /// average over no value are [`Value::Missing`]. The values of a
    /// `float` column are added in the order of the answer of `select`.
    ///
    /// The columns the query names play no part. From a column file only
    /// the indexed column, the columns of the conditions, the row numbers
    /// and the columns the list names are read, each as `select` reads
    /// it, so a [`Aggregate::Count`] alone reads no other column. What is
    /// read is counted in [`Counts::files_read_by_select`] and
    /// [`Counts::column_bytes_read_by_select`].
    ///
    /// A query that [`Table::select`] refuses is refused here with the
    /// same [`Error::Query`]. The list is refused with
    /// [`Error::Aggregate`] when it is empty, when it names a column the
    /// table does not have or one of another projection than that of the
    /// query, and when it asks for the sum or the average of a `text`
    /// column. No file is read then. Fails with [`Error::SumTooLarge`]
    /// when the sum of an `int` column does not fit an `i64`; its average
    /// is still right. Fails with [`Error::ColumnFile`] when a column
    /// file cannot be read.
    pub fn aggregate(&self, query: &Query, aggregates: &[Aggregate]) -> Result<Vec<Value>, Error> {
        let checked = self.check_query(query).map_err(Error::Query)?;
        let (wanted, places) = self
            .check_aggregates(checked.projection, aggregates)
            .map_err(Error::Aggregate)?;
        let mut state = self.state();
        let State {
            projections,
            select_counts,
            deleted,
            ..
        } = &mut *state;
        let asked = Asked {
            low: &query.low,
            high: &query.high,
            conditions: &checked.conditions,
            wanted: &wanted,
        };
        let rows =
            projections[checked.projection].select(&self.folder, &asked, deleted, select_counts)?;
        let values = aggregates
            .iter()
            .zip(places)
            .map(|(aggregate, place)| aggregate.over(&rows, place));
        values.collect()
    }

    /// Checks a list of what to compute against the description of the
    /// table, for a query on the projection at the place `at`. Returns
    /// the positions in that projection of the columns the list names,
    /// each once, and for each [`Aggregate`] the place of its column
    /// among them. The place of a [`Aggregate::Count`] is 0 and stands
    /// for nothing.
    fn check_aggregates(
        &self,
        at: usize,
        aggregates: &[Aggregate],
    ) -> Result<(Vec<usize>, Vec<usize>), AggregateError> {
        if aggregates.is_empty() {
            return Err(AggregateError::Empty);
        }
        let projections = self.description.projections();
        let projection = &projections[at];
        let mut wanted = Vec::new();
        let mut places = Vec::with_capacity(aggregates.len());
        for aggregate in aggregates {
            let Some(name) = aggregate.column() else {
                places.push(0);
                continue;
            };
            let mut columns = self.description.columns().iter();
            let Some(column) = columns.find(|column| column.name() == name) else {
                return Err(AggregateError::UnknownColumn(name.to_string()));
            };
            let Some(position) = projection.columns().iter().position(|one| one == name) else {
                let other = projections
                    .iter()
                    .find(|other| other.columns().iter().any(|one| one == name))
                    .expect("every column of a table is in a projection");
                return Err(AggregateError::OtherProjection {
                    column: name.to_string(),
                    projection: other.name().to_string(),
                    queried: projection.name().to_string(),
                });
            };
            let added = matches!(aggregate, Aggregate::Sum(_) | Aggregate::Avg(_));
            if added && column.column_type() == crate::ColumnType::Text {
                return Err(AggregateError::Text {
                    aggregate: aggregate.name(),
                    column: name.to_string(),
                });
            }
            let place = wanted.iter().position(|one| *one == position);
            places.push(place.unwrap_or_else(|| {
                wanted.push(position);
                wanted.len() - 1
            }));
        }
        Ok((wanted, places))
    }

    /// Deletes the rows with the row numbers `row_numbers`. Returns how
    /// many rows it deleted. A number that no row of the table has, and
    /// the number of a row that is already deleted, are not counted and
    /// are no error, and a number that is given twice counts once.
    ///
    /// A deleted row is in no answer of [`Table::select`] and
    /// [`Table::rows_of`] after this, in any projection. The delete puts
    /// the row number onto the table's list of deleted rows and changes
    /// no column file. The row number is not given again: a row that is
    /// inserted later gets a new one, also when its values equal those of
    /// a deleted row.
    ///
    /// The delete is added to the log of the table before this returns:
    /// one delete record for each deleted row, whose key is the row
    /// number, in ascending order, and the records of all rows with one
    /// write. With [`Options::sync_writes`] the log is forced to disk too.
    /// So a table that is dropped or whose program crashes after this
    /// returned has the rows deleted when it is opened again. A call that
    /// deletes no row writes nothing. When the write took the log past
    /// [`Options::max_log_bytes`], a save point is made before this
    /// returns.
    ///
    /// Fails with [`Error::Io`] when the records cannot be added to the
    /// log: no row is deleted then. Fails with [`Error::Io`] when the
    /// save point cannot be made, and, with [`Options::sync_writes`],
    /// when the log cannot be forced to disk: the rows are deleted then,
    /// in the table and in the log. After a forcing that failed, by an
    /// insert or by a delete, the table takes no more deletes and no more
    /// rows: this fails with [`Error::LogNotForced`] and changes nothing,
    /// until the table is opened again.
    pub fn delete_rows(&self, row_numbers: &[u64]) -> Result<u64, Error> {
        let mut state = self.state();
        self.delete_numbers(&mut state, row_numbers)
    }

    /// Deletes every row that `query` selects: the rows of one projection
    /// whose indexed value is in the range of the query and that pass
    /// every condition of it, as [`Table::select`] finds them. A query
    /// with no range and no condition deletes every row of the table. The rows are deleted as [`Table::delete_rows`]
    /// deletes them, from every projection, with one write to the log.
    /// Returns how many rows it deleted.
    ///
    /// The columns the query names play no part. Of the column files
    /// whose range overlaps the range of the query, the indexed column is
    /// read, the columns of the conditions when a row is in the range,
    /// and the row numbers when a row passes them too; what is read
    /// is not counted in [`Counts::files_read_by_select`] and
    /// [`Counts::column_bytes_read_by_select`].
    ///
    /// A query that [`Table::select`] refuses is refused here with the
    /// same [`Error::Query`], one with a named column that is refused
    /// too, and no row is deleted. Fails with [`Error::ColumnFile`] when
    /// a column file cannot be read, and no row is deleted. Fails as
    /// [`Table::delete_rows`] does.
    pub fn delete(&self, query: &Query) -> Result<u64, Error> {
        let checked = self.check_query(query).map_err(Error::Query)?;
        let asked = Asked {
            low: &query.low,
            high: &query.high,
            conditions: &checked.conditions,
            wanted: &[],
        };
        let mut state = self.state();
        let selected = state.projections[checked.projection].select(
            &self.folder,
            &asked,
            &state.deleted,
            &mut SelectCounts::default(),
        )?;
        let row_numbers: Vec<u64> = selected.iter().map(|row| row.number).collect();
        self.delete_numbers(&mut state, &row_numbers)
    }

    /// Deletes the rows with the row numbers `row_numbers` from the state
    /// of the table, whose lock the caller holds: see
    /// [`Table::delete_rows`].
    fn delete_numbers(&self, state: &mut State, row_numbers: &[u64]) -> Result<u64, Error> {
        let mut log = self.log();
        if log.not_forced {
            return Err(Error::LogNotForced);
        }
        // Every number from 1 to below the next row number is the number
        // of a row, and no other number is.
        let rows: BTreeSet<u64> = row_numbers
            .iter()
            .copied()
            .filter(|number| (1..state.next_row).contains(number))
            .filter(|number| !state.deleted.contains(number))
            .collect();
        if rows.is_empty() {
            return Ok(0);
        }
        let records: Vec<LogRecord<u64>> = rows.iter().map(|&row| delete_record(row)).collect();
        log.append(&records)?;
        // The records are in the log, so the rows are deleted in the
        // table too, whether the log can be forced to disk or not.
        let count = rows.len() as u64;
        state.deleted.extend(rows);
        self.force_log(&mut log)?;
        self.save_point_when_the_log_is_large(state, &mut log)?;
        Ok(count)
    }

    /// Checks a query against the description of the table. Returns the
    /// place of the projection the query is on, the positions in that
    /// projection of the columns of the answer, and its conditions, each
    /// with the position of its column.
    fn check_query<'a>(&self, query: &'a Query) -> Result<Checked<'a>, QueryError> {
        let projections = self.description.projections();
        // The place of the projection a column of the table is in.
        let projection_of = |name: &str| {
            let with_the_column =
                |projection: &Projection| projection.columns().iter().any(|column| column == name);
            projections
                .iter()
                .position(with_the_column)
                .ok_or_else(|| QueryError::UnknownColumn(name.to_string()))
        };
        let at = projection_of(&query.indexed)?;
        let projection = &projections[at];
        if projection.indexed() != query.indexed {
            return Err(QueryError::NotIndexed {
                column: query.indexed.clone(),
                projection: projection.name().to_string(),
                indexed: projection.indexed().to_string(),
            });
        }
        let wanted = match &query.columns {
            None => (0..projection.columns().len()).collect(),
            Some(names) => {
                let mut wanted = Vec::with_capacity(names.len());
                for name in names {
                    let other = projection_of(name)?;
                    if other != at {
                        return Err(QueryError::OtherProjection {
                            column: name.clone(),
                            projection: projections[other].name().to_string(),
                            queried: projection.name().to_string(),
                        });
                    }
                    let position = projection.columns().iter().position(|one| one == name);
                    wanted.push(position.expect("the column is in the projection"));
                }
                wanted
            }
        };
        let type_of = |name: &str| {
            let mut columns = self.description.columns().iter();
            columns
                .find(|column| column.name() == name)
                .expect("a projection names columns of its table")
                .column_type()
        };
        let column_type = type_of(&query.indexed);
        for (end, which) in [(&query.low, RangeEnd::Low), (&query.high, RangeEnd::High)] {
            let value = match end {
                End::Open => continue,
                End::Included(value) | End::NotIncluded(value) => value,
            };
            match value.column_type() {
                None => return Err(QueryError::MissingEnd { end: which }),
                Some(value_type) if value_type != column_type => {
                    return Err(QueryError::WrongEndType {
                        end: which,
                        column: query.indexed.clone(),
                        column_type,
                        value_type,
                    })
                }
                Some(_) => {
                    if matches!(value, Value::Float(number) if number.is_nan()) {
                        return Err(QueryError::NotANumberEnd { end: which });
                    }
                }
            }
        }
        let mut conditions = Vec::with_capacity(query.conditions.len());
        for condition in &query.conditions {
            let name = &condition.column;
            let Ok(other) = projection_of(name) else {
                return Err(QueryError::UnknownConditionColumn(name.clone()));
            };
            if other != at {
                return Err(QueryError::ConditionOtherProjection {
                    column: name.clone(),
                    projection: projections[other].name().to_string(),
                    queried: projection.name().to_string(),
                });
            }
            let column_type = type_of(name);
            match condition.value.column_type() {
                None => {
                    return Err(QueryError::MissingCondition {
                        column: name.clone(),
                    })
                }
                Some(value_type) if value_type != column_type => {
                    return Err(QueryError::WrongConditionType {
                        column: name.clone(),
                        column_type,
                        value_type,
                    })
                }
                Some(_) => {
                    if matches!(condition.value, Value::Float(number) if number.is_nan()) {
                        return Err(QueryError::NotANumberCondition {
                            column: name.clone(),
                        });
                    }
                }
            }
            let position = projection.columns().iter().position(|one| one == name);
            conditions.push((
                position.expect("the column is in the projection"),
                condition,
            ));
        }
        Ok(Checked {
            projection: at,
            wanted,
            conditions,
        })
    }

    /// The state of the table, with its lock held.
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect(LOCK_POISONED)
    }

    /// The log of the table, with its lock held. The caller holds the
    /// lock of the state.
    fn log(&self) -> MutexGuard<'_, Log> {
        self.log.lock().expect(LOCK_POISONED)
    }

    /// Checks the values of one row against the columns of the table.
    fn check_row(&self, values: &[Value]) -> Result<(), RowError> {
        check_row(&self.description, &self.indexed, values)
    }

    /// The description of the table: the one it was made with.
    pub fn description(&self) -> &Description {
        &self.description
    }

    /// Closes the table, and gives up the lock on its folder. It makes a
    /// save point: every open bucket that holds rows is written as a
    /// column file, then the row numbers of the deleted rows are written
    /// as the file `deleted-rows`, then the table's list is written into
    /// the folder as the file `table-list` and forced to disk, and then
    /// the log is started again, empty.
    ///
    /// A table that is dropped gives up the lock too, and writes nothing:
    /// the rows and the deletes since its last save point are in its log,
    /// and [`Table::open`] puts them back.
    ///
    /// Fails with [`Error::Io`] when a file cannot be written. The table is
    /// closed then too, and opens with every row it had: the log was not
    /// emptied.
    pub fn close(self) -> Result<(), Error> {
        let mut state = self.state();
        let mut log = self.log();
        state.save_point(&self.folder, &mut log.writer)
    }
}

/// For every column of the table, whether it is the indexed column of its
/// projection.
fn indexed_columns(description: &Description) -> Vec<bool> {
    description
        .columns()
        .iter()
        .map(|column| {
            description
                .projections()
                .iter()
                .any(|projection| projection.indexed() == column.name())
        })
        .collect()
}

/// Checks the values of one row against the columns of a table.
/// `indexed` is what [`indexed_columns`] gives for the description.
fn check_row(
    description: &Description,
    indexed: &[bool],
    values: &[Value],
) -> Result<(), RowError> {
    let columns = description.columns();
    if values.len() != columns.len() {
        return Err(RowError::WrongCount {
            values: values.len(),
            columns: columns.len(),
        });
    }
    for ((column, value), &indexed) in columns.iter().zip(values).zip(indexed) {
        let name = || column.name().to_string();
        match value.column_type() {
            None if indexed => return Err(RowError::MissingIndexed { column: name() }),
            None => {}
            Some(value_type) if value_type != column.column_type() => {
                return Err(RowError::WrongType {
                    column: name(),
                    column_type: column.column_type(),
                    value_type,
                })
            }
            Some(_) => {
                if matches!(value, Value::Float(number) if number.is_nan()) {
                    return Err(RowError::NotANumber { column: name() });
                }
            }
        }
    }
    Ok(())
}

/// Checks the settings of a table: none of the three is 0.
fn check_options(options: &Options) -> Result<(), Error> {
    if options.max_log_bytes == 0 {
        return Err(Error::ZeroMaxLogBytes);
    }
    if options.bucket_rows == 0 {
        return Err(Error::ZeroBucketRows);
    }
    if options.max_open_buckets == 0 {
        return Err(Error::ZeroMaxOpenBuckets);
    }
    Ok(())
}

/// Removes from `folder` what a table that stopped without a close left
/// there: the files with a temporary name, of a write that did not finish,
/// and the column files whose numbers are not in `named`, the numbers of
/// the column files of the table's list, in ascending order. Only regular
/// files with exactly such a name are removed: a file with any other name
/// stays, and so does every folder.
fn remove_leftover_files(folder: &Path, named: &[u64]) -> io::Result<()> {
    for entry in fs::read_dir(folder)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let is_leftover = if is_column_file_name(name) {
            // A column file that was being written, or one with a number
            // the list does not name.
            column_file_number(name).is_none_or(|number| named.binary_search(&number).is_err())
        } else {
            name == table_list::TEMPORARY_FILE_NAME
                || name == deleted_rows::TEMPORARY_FILE_NAME
                || name == description_file::TEMPORARY_FILE_NAME
        };
        if is_leftover && entry.file_type()?.is_file() {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(())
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
    #[cfg(test)]
    FOLDERS_FORCED.with(|forced| forced.borrow_mut().push(folder.to_path_buf()));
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
thread_local! {
    /// The folders `sync_folder` was called for on this thread, in order.
    static FOLDERS_FORCED: std::cell::RefCell<Vec<PathBuf>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// The folder that holds `path`. For a relative path of one name that is
/// the current folder.
fn folder_above(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table_list::{KeyedList, ProjectionList};
    use crate::{
        ColumnType, Comparison, DeletedRowsError, DescriptionFileError, TableColumn, TableListError,
    };
    use pli_engine::{open_column_file, ColumnValue};
    use std::cmp::Ordering;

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

    /// The counts of a table with this many column files that has answered
    /// no query.
    fn no_select(column_files: u64) -> Counts {
        Counts {
            column_files,
            files_read_by_select: 0,
            column_bytes_read_by_select: 0,
            rows_from_log: 0,
            deleted_rows: 0,
        }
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
        assert_eq!(names(&path), ["lock", "log", "table-description"]);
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

    /// A table with a projection indexed on an `int`, one on a `float`,
    /// which is not its first column, and one on a `text` column.
    fn typed() -> Description {
        Description::new(
            [
                TableColumn::new("id", ColumnType::Int),
                TableColumn::new("name", ColumnType::Text),
                TableColumn::new("price", ColumnType::Float),
                TableColumn::new("note", ColumnType::Text),
                TableColumn::new("count", ColumnType::Int),
            ],
            [
                Projection::new("by_id", ["id", "note"], "id"),
                Projection::new("by_price", ["count", "price"], "price"),
                Projection::new("by_name", ["name"], "name"),
            ],
        )
        .expect("a description")
    }

    fn text(text: &str) -> Value {
        Value::Text(text.to_string())
    }

    /// A row of the table `typed` with these three indexed values.
    fn typed_row(id: i64, name: &str, price: f64) -> Vec<Value> {
        vec![
            Value::Int(id),
            text(name),
            Value::Float(price),
            text(&format!("note {id}")),
            Value::Int(id * 10),
        ]
    }

    fn row(number: u64, values: impl IntoIterator<Item = Value>) -> Row {
        Row {
            number,
            values: values.into_iter().collect(),
        }
    }

    /// A table `typed` with buckets of `bucket_rows` rows.
    fn typed_table(folder: &Path, bucket_rows: usize, max_open_buckets: usize) -> Table {
        let options = Options {
            bucket_rows,
            max_open_buckets,
            ..Options::default()
        };
        Table::create_with(folder, typed(), options).expect("create")
    }

    /// Everything a refused row must leave as it was: the rows of every
    /// projection, the counts and the names of the files.
    fn everything(table: &Table, folder: &Path) -> (Vec<Vec<Row>>, Counts, Vec<String>) {
        let rows = ["by_id", "by_price", "by_name"]
            .map(|name| table.rows_of(name).expect("rows"))
            .to_vec();
        (rows, table.counts(), names(folder))
    }

    /// The rows of a column file: the row numbers, and every value.
    fn rows_of_file(path: &Path) -> Vec<Row> {
        let mut file = open_column_file(path).expect("open the column file");
        let numbers = file.read_row_numbers().expect("the row numbers");
        let columns: Vec<_> = (0..file.column_count())
            .map(|position| file.read_column(position).expect("a column"))
            .collect();
        numbers
            .iter()
            .enumerate()
            .map(|(at, &number)| {
                let values = columns.iter().map(|column| match column.value(at) {
                    None => Value::Missing,
                    Some(ColumnValue::Int(number)) => Value::Int(number),
                    Some(ColumnValue::Float(number)) => Value::Float(number),
                    Some(ColumnValue::Text(text)) => Value::Text(text.to_string()),
                });
                row(number, values)
            })
            .collect()
    }

    #[test]
    fn one_row_gets_the_row_number_1_and_is_in_every_projection() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = Table::create(folder.path(), typed()).expect("create");
        for name in ["by_id", "by_price", "by_name"] {
            assert_eq!(table.rows_of(name).expect("rows"), []);
        }

        let number = table.insert(&typed_row(7, "seven", 1.5)).expect("insert");
        assert_eq!(number, 1);
        assert_eq!(
            table.rows_of("by_id").expect("rows"),
            [row(1, [Value::Int(7), text("note 7")])]
        );
        // The columns of a projection are in its order, not the table's.
        assert_eq!(
            table.rows_of("by_price").expect("rows"),
            [row(1, [Value::Int(70), Value::Float(1.5)])]
        );
        assert_eq!(
            table.rows_of("by_name").expect("rows"),
            [row(1, [text("seven")])]
        );
        assert_eq!(table.counts(), no_select(0));
        assert_eq!(names(folder.path()), ["lock", "log", "table-description"]);
    }

    #[test]
    fn row_numbers_start_at_1_and_go_up_by_one() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = Table::create(folder.path(), typed()).expect("create");
        assert_eq!(table.insert(&typed_row(5, "e", 5.0)).expect("insert"), 1);
        assert_eq!(table.insert(&typed_row(3, "c", 3.0)).expect("insert"), 2);
        let numbers = table
            .insert_rows(&[typed_row(9, "i", 9.0), typed_row(1, "a", 1.0)])
            .expect("insert");
        assert_eq!(numbers, [3, 4]);
        assert_eq!(table.insert_rows(&[]).expect("insert"), Vec::<u64>::new());
        assert_eq!(table.insert(&typed_row(2, "b", 2.0)).expect("insert"), 5);
        let numbers: Vec<u64> = table
            .rows_of("by_id")
            .expect("rows")
            .iter()
            .map(|row| row.number)
            .collect();
        assert_eq!(numbers, [4, 5, 2, 1, 3]);
    }

    #[test]
    fn rows_with_equal_indexed_values_are_all_kept() {
        // With a bucket of 4 rows, some of the equal rows are in a file
        // and some in an open bucket.
        for bucket_rows in [4, 1000] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let table = typed_table(folder.path(), bucket_rows, 4);
            for id in 1..=6 {
                table.insert(&typed_row(id, "same", 2.5)).expect("insert");
            }
            table.insert(&typed_row(3, "same", 2.5)).expect("insert");

            let by_name = table.rows_of("by_name").expect("rows");
            assert_eq!(
                by_name,
                (1..=7).map(|n| row(n, [text("same")])).collect::<Vec<_>>()
            );
            let by_price = table.rows_of("by_price").expect("rows");
            let numbers: Vec<u64> = by_price.iter().map(|row| row.number).collect();
            assert_eq!(numbers, [1, 2, 3, 4, 5, 6, 7]);
            assert_eq!(by_price[6].values, [Value::Int(30), Value::Float(2.5)]);
            // The two rows with the id 3, in the order of their numbers.
            let by_id = table.rows_of("by_id").expect("rows");
            let numbers: Vec<u64> = by_id.iter().map(|row| row.number).collect();
            assert_eq!(numbers, [1, 2, 3, 7, 4, 5, 6]);
        }
    }

    /// Each kind of refused row of the table `typed`, with its error.
    fn refused_rows() -> Vec<(Vec<Value>, RowError, &'static str)> {
        let mut fewer = typed_row(1, "a", 1.0);
        fewer.pop();
        let mut more = typed_row(1, "a", 1.0);
        more.push(Value::Int(1));
        let mut wrong_type = typed_row(1, "a", 1.0);
        wrong_type[4] = Value::Float(1.0);
        let mut wrong_type_indexed = typed_row(1, "a", 1.0);
        wrong_type_indexed[1] = Value::Int(1);
        let mut missing_indexed = typed_row(1, "a", 1.0);
        missing_indexed[2] = Value::Missing;
        let mut not_a_number = typed_row(1, "a", 1.0);
        not_a_number[2] = Value::Float(f64::NAN);
        vec![
            (
                fewer,
                RowError::WrongCount {
                    values: 4,
                    columns: 5,
                },
                "the row has 4 values, and the table has 5 columns",
            ),
            (
                more,
                RowError::WrongCount {
                    values: 6,
                    columns: 5,
                },
                "the row has 6 values, and the table has 5 columns",
            ),
            (
                Vec::new(),
                RowError::WrongCount {
                    values: 0,
                    columns: 5,
                },
                "the row has 0 values, and the table has 5 columns",
            ),
            (
                wrong_type,
                RowError::WrongType {
                    column: "count".to_string(),
                    column_type: ColumnType::Int,
                    value_type: ColumnType::Float,
                },
                "the column \"count\" is of the type int, and its value is of the type float",
            ),
            (
                wrong_type_indexed,
                RowError::WrongType {
                    column: "name".to_string(),
                    column_type: ColumnType::Text,
                    value_type: ColumnType::Int,
                },
                "the column \"name\" is of the type text, and its value is of the type int",
            ),
            (
                missing_indexed,
                RowError::MissingIndexed {
                    column: "price".to_string(),
                },
                "the column \"price\" is indexed, and its value is missing",
            ),
            (
                not_a_number,
                RowError::NotANumber {
                    column: "price".to_string(),
                },
                "the value of the column \"price\" is \"not a number\"",
            ),
        ]
    }

    #[test]
    fn each_refused_row_has_its_message_and_leaves_the_table_unchanged() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        for id in 1..=5 {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
        }
        let before = everything(&table, folder.path());

        for (values, expected, message) in refused_rows() {
            let error = table.insert(&values).expect_err("a refused row");
            assert_eq!(error.to_string(), format!("the row is refused: {message}"));
            let Error::Row(error) = error else {
                panic!("{error:?}");
            };
            assert_eq!(error, expected);
            assert_eq!(everything(&table, folder.path()), before);

            let error = table.insert_rows(&[values]).expect_err("a refused row");
            assert_eq!(
                error.to_string(),
                format!("row 1 of the list is refused: {message}")
            );
            assert_eq!(everything(&table, folder.path()), before);
        }
        // No row number was used up.
        assert_eq!(table.insert(&typed_row(6, "a", 1.0)).expect("insert"), 6);
    }

    #[test]
    fn a_not_a_number_is_refused_in_a_column_that_is_not_indexed_too() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let description = Description::new(
            [
                TableColumn::new("id", ColumnType::Int),
                TableColumn::new("price", ColumnType::Float),
            ],
            [Projection::new("all", ["id", "price"], "id")],
        )
        .expect("a description");
        let table = Table::create(folder.path(), description).expect("create");
        let error = table
            .insert(&[Value::Int(1), Value::Float(f64::NAN)])
            .expect_err("not a number");
        assert_eq!(
            error.to_string(),
            "the row is refused: the value of the column \"price\" is \"not a number\""
        );
        assert_eq!(table.rows_of("all").expect("rows"), []);
    }

    #[test]
    fn insert_rows_with_a_bad_row_in_the_middle_inserts_none() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        table
            .insert_rows(&[typed_row(1, "a", 1.0), typed_row(2, "b", 2.0)])
            .expect("insert");
        let before = everything(&table, folder.path());

        for (bad, expected, message) in refused_rows() {
            let rows = [
                typed_row(3, "c", 3.0),
                typed_row(4, "d", 4.0),
                bad,
                typed_row(5, "e", 5.0),
            ];
            let error = table.insert_rows(&rows).expect_err("a refused row");
            assert_eq!(
                error.to_string(),
                format!("row 3 of the list is refused: {message}")
            );
            let Error::RowOfList { row: 3, error } = error else {
                panic!("{error:?}");
            };
            assert_eq!(error, expected);
            assert_eq!(everything(&table, folder.path()), before);
        }
        // The next rows get the numbers after the rows that are there.
        let numbers = table
            .insert_rows(&[typed_row(3, "c", 3.0), typed_row(4, "d", 4.0)])
            .expect("insert");
        assert_eq!(numbers, [3, 4]);
    }

    /// The names of the column files in `folder`, sorted.
    fn column_files(folder: &Path) -> Vec<String> {
        let mut names = names(folder);
        names.retain(|name| name.starts_with("columns-"));
        names
    }

    #[test]
    fn insert_rows_inserts_none_when_a_column_file_cannot_be_written() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        table.insert(&typed_row(1, "a", 1.0)).expect("insert");
        // Rows 2 and 4 each fill a bucket of every projection: the files 1
        // to 3 and 4 to 6. A folder has the name of the fifth, so that one
        // cannot be written, in the middle of the list.
        let blocker = folder.path().join("columns-000005");
        fs::create_dir(&blocker).expect("make a folder");
        let before = everything(&table, folder.path());
        assert_eq!(before.1, no_select(0));
        let rows: Vec<Vec<Value>> = (2..=9)
            .map(|id| typed_row(id, &format!("name {id}"), id as f64))
            .collect();

        for _ in 0..2 {
            let error = table.insert_rows(&rows).expect_err("a failed write");
            assert!(matches!(error, Error::Io(_)), "{error:?}");
            // None of the list is in the table, and the files that were
            // written for it are gone.
            assert_eq!(everything(&table, folder.path()), before);
        }

        // With the file writable, the same list goes in once, with the row
        // numbers and the file numbers a table gives that never failed.
        fs::remove_dir(&blocker).expect("remove the folder");
        let numbers = table.insert_rows(&rows).expect("insert");
        assert_eq!(numbers, [2, 3, 4, 5, 6, 7, 8, 9]);
        for name in ["by_id", "by_price", "by_name"] {
            let rows = table.rows_of(name).expect("rows");
            let mut numbers: Vec<u64> = rows.iter().map(|row| row.number).collect();
            numbers.sort();
            assert_eq!(numbers, [1, 2, 3, 4, 5, 6, 7, 8, 9], "{name}");
        }
        let written = column_files(folder.path());
        assert_eq!(table.counts().column_files, written.len() as u64);
        let expected: Vec<String> = (1..=written.len())
            .map(|number| format!("columns-{number:06}"))
            .collect();
        assert_eq!(written, expected);
        assert!(written.len() >= 6, "{written:?}");
    }

    #[test]
    fn insert_rows_that_fills_no_bucket_inserts_all_while_no_file_can_be_written() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 4, 4);
        fs::create_dir(folder.path().join("columns-000001")).expect("make a folder");
        let numbers = table
            .insert_rows(&[typed_row(1, "a", 1.0), typed_row(2, "b", 2.0)])
            .expect("insert");
        assert_eq!(numbers, [1, 2]);
        assert_eq!(table.insert(&typed_row(3, "c", 3.0)).expect("insert"), 3);
        assert_eq!(table.rows_of("by_id").expect("rows").len(), 3);
        assert_eq!(table.counts(), no_select(0));
    }

    #[test]
    fn insert_keeps_the_row_that_filled_a_bucket_which_cannot_be_written() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        assert_eq!(table.insert(&typed_row(1, "a", 1.0)).expect("insert"), 1);
        let blocker = folder.path().join("columns-000001");
        fs::create_dir(&blocker).expect("make a folder");

        // The row fills a bucket of every projection, and none is written.
        // The row is in the table, with the next row number.
        let error = table
            .insert(&typed_row(2, "b", 2.0))
            .expect_err("a failed write");
        assert!(matches!(error, Error::Io(_)), "{error:?}");
        let with_the_row = everything(&table, folder.path());
        assert_eq!(with_the_row.1, no_select(0));
        assert_eq!(
            with_the_row.0[0],
            [
                row(1, [Value::Int(1), text("note 1")]),
                row(2, [Value::Int(2), text("note 2")]),
            ]
        );
        for rows in &with_the_row.0 {
            assert_eq!(rows.len(), 2);
        }

        // The next insert writes the bucket first: it fails while it
        // cannot, and the table is unchanged.
        for _ in 0..2 {
            let error = table
                .insert(&typed_row(3, "c", 3.0))
                .expect_err("a failed write");
            assert!(matches!(error, Error::Io(_)), "{error:?}");
            assert_eq!(everything(&table, folder.path()), with_the_row);
        }
        let error = table
            .insert_rows(&[typed_row(3, "c", 3.0)])
            .expect_err("a failed write");
        assert!(matches!(error, Error::Io(_)), "{error:?}");
        assert_eq!(everything(&table, folder.path()), with_the_row);

        // When it can, the row after it gets the number after it.
        fs::remove_dir(&blocker).expect("remove the folder");
        assert_eq!(table.insert(&typed_row(3, "c", 3.0)).expect("insert"), 3);
        assert_eq!(table.counts(), no_select(3));
        assert_eq!(
            column_files(folder.path()),
            ["columns-000001", "columns-000002", "columns-000003"]
        );
        for name in ["by_id", "by_price", "by_name"] {
            assert_eq!(table.rows_of(name).expect("rows").len(), 3, "{name}");
        }
    }

    #[test]
    fn a_column_that_is_not_indexed_takes_a_missing_value() {
        // In an open bucket, and in a column file.
        for bucket_rows in [1000, 2] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let table = typed_table(folder.path(), bucket_rows, 4);
            let mut values = typed_row(1, "a", 1.0);
            values[3] = Value::Missing;
            values[4] = Value::Missing;
            table.insert(&values).expect("insert");
            table.insert(&typed_row(2, "b", 2.0)).expect("insert");
            assert_eq!(
                table.rows_of("by_id").expect("rows"),
                [
                    row(1, [Value::Int(1), Value::Missing]),
                    row(2, [Value::Int(2), text("note 2")]),
                ]
            );
            assert_eq!(
                table.rows_of("by_price").expect("rows"),
                [
                    row(1, [Value::Missing, Value::Float(1.0)]),
                    row(2, [Value::Int(20), Value::Float(2.0)]),
                ]
            );
        }
    }

    #[test]
    fn both_zeros_and_both_infinities_are_indexed_floats() {
        // In open buckets, and in column files.
        for bucket_rows in [1000, 3] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let table = typed_table(folder.path(), bucket_rows, 4);
            let prices = [0.0, f64::INFINITY, -0.0, f64::NEG_INFINITY, 1.0, -1.0];
            for (at, price) in prices.into_iter().enumerate() {
                table
                    .insert(&typed_row(at as i64, "a", price))
                    .expect("insert");
            }
            let rows = table.rows_of("by_price").expect("rows");
            let numbers: Vec<u64> = rows.iter().map(|row| row.number).collect();
            // The two zeros are one value: they are in the order of their
            // row numbers.
            assert_eq!(numbers, [4, 6, 1, 3, 5, 2]);
            let bits: Vec<u64> = rows
                .iter()
                .map(|row| match row.values[1] {
                    Value::Float(price) => price.to_bits(),
                    _ => panic!("a float"),
                })
                .collect();
            // An indexed `-0.0` is kept as `0.0`.
            let expected = [f64::NEG_INFINITY, -1.0, 0.0, 0.0, 1.0, f64::INFINITY];
            assert_eq!(bits, expected.map(f64::to_bits));
        }
    }

    #[test]
    fn a_float_that_is_not_indexed_keeps_its_bits() {
        for bucket_rows in [1000, 2] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let description = Description::new(
                [
                    TableColumn::new("id", ColumnType::Int),
                    TableColumn::new("price", ColumnType::Float),
                ],
                [Projection::new("all", ["id", "price"], "id")],
            )
            .expect("a description");
            let options = Options {
                bucket_rows,
                max_open_buckets: 2,
                ..Options::default()
            };
            let table = Table::create_with(folder.path(), description, options).expect("create");
            table
                .insert_rows(&[
                    vec![Value::Int(1), Value::Float(-0.0)],
                    vec![Value::Int(2), Value::Float(0.0)],
                ])
                .expect("insert");
            let rows = table.rows_of("all").expect("rows");
            let bits: Vec<u64> = rows
                .iter()
                .map(|row| match row.values[1] {
                    Value::Float(price) => price.to_bits(),
                    _ => panic!("a float"),
                })
                .collect();
            assert_eq!(bits, [(-0.0_f64).to_bits(), 0.0_f64.to_bits()]);
        }
    }

    #[test]
    fn the_empty_text_is_an_indexed_value() {
        for bucket_rows in [1000, 2] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let table = typed_table(folder.path(), bucket_rows, 4);
            for (id, name) in [(1, "b"), (2, ""), (3, "a"), (4, "")] {
                table.insert(&typed_row(id, name, 1.0)).expect("insert");
            }
            assert_eq!(
                table.rows_of("by_name").expect("rows"),
                [
                    row(2, [text("")]),
                    row(4, [text("")]),
                    row(3, [text("a")]),
                    row(1, [text("b")]),
                ]
            );
        }
    }

    #[test]
    fn a_bucket_that_fills_is_written_as_a_column_file() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 4, 3);
        for id in [40, 10, 30] {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
        }
        assert_eq!(table.counts(), no_select(0));
        assert_eq!(names(folder.path()), ["lock", "log", "table-description"]);

        // The fourth row fills the one open bucket of every projection.
        // The files get their numbers in the order of the projections.
        table.insert(&typed_row(20, "b", 2.0)).expect("insert");
        assert_eq!(table.counts(), no_select(3));
        assert_eq!(
            names(folder.path()),
            [
                "columns-000001",
                "columns-000002",
                "columns-000003",
                "lock",
                "log",
                "table-description"
            ]
        );
        // The file has the row numbers and every column of the
        // projection, the indexed one too.
        assert_eq!(
            rows_of_file(&folder.path().join("columns-000001")),
            [
                row(2, [Value::Int(10), text("note 10")]),
                row(4, [Value::Int(20), text("note 20")]),
                row(3, [Value::Int(30), text("note 30")]),
                row(1, [Value::Int(40), text("note 40")]),
            ]
        );
        assert_eq!(
            rows_of_file(&folder.path().join("columns-000003")),
            [
                row(1, [text("a")]),
                row(2, [text("a")]),
                row(3, [text("a")]),
                row(4, [text("b")]),
            ]
        );
        {
            let state = table.state();
            let by_id = &state.projections[0];
            // The lowest and the highest indexed value of the file are in
            // the range index of the projection.
            assert_eq!(by_id.files_with(&Value::Int(10)), [1]);
            assert_eq!(by_id.files_with(&Value::Int(25)), [1]);
            assert_eq!(by_id.files_with(&Value::Int(40)), [1]);
            assert_eq!(by_id.files_with(&Value::Int(9)), Vec::<u64>::new());
            assert_eq!(by_id.files_with(&Value::Int(41)), Vec::<u64>::new());
            assert_eq!(state.projections[1].files_with(&Value::Float(1.5)), [2]);
            assert_eq!(state.projections[2].files_with(&text("aa")), [3]);
            assert_eq!(
                state.projections[2].files_with(&text("c")),
                Vec::<u64>::new()
            );
            // The range of the bucket was split, as `OpenBuckets` does it:
            // at the key in the middle.
            assert_eq!(by_id.open_bucket_count(), 2);
            assert_eq!(state.projections[1].open_bucket_count(), 2);
            assert_eq!(state.projections[2].open_bucket_count(), 2);
        }

        // The upper half, from 30 on, fills next: the lower half holds
        // the row with the id 5 and stays open. The other two projections
        // have filled a bucket one row earlier, so this is the sixth file.
        for id in [5, 30, 31, 32, 33] {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
        }
        assert_eq!(
            rows_of_file(&folder.path().join("columns-000006")),
            [
                row(6, [Value::Int(30), text("note 30")]),
                row(7, [Value::Int(31), text("note 31")]),
                row(8, [Value::Int(32), text("note 32")]),
                row(9, [Value::Int(33), text("note 33")]),
            ]
        );
        let state = table.state();
        assert_eq!(state.projections[0].files_with(&Value::Int(30)), [1, 6]);
        assert_eq!(state.projections[0].open_bucket_count(), 3);
    }

    #[test]
    fn the_rows_of_a_file_are_in_the_order_of_their_values_and_then_their_numbers() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 6, 1);
        let rows = [
            (3, "c", 2.0),
            (1, "b", f64::INFINITY),
            (3, "", -0.0),
            (2, "b", 0.0),
            (1, "a", f64::NEG_INFINITY),
            (3, "b", 2.0),
        ];
        for (id, name, price) in rows {
            table.insert(&typed_row(id, name, price)).expect("insert");
        }
        assert_eq!(table.counts(), no_select(3));
        let numbers = |name: &str| -> Vec<u64> {
            rows_of_file(&folder.path().join(name))
                .iter()
                .map(|row| row.number)
                .collect()
        };
        assert_eq!(numbers("columns-000001"), [2, 5, 4, 1, 3, 6]);
        assert_eq!(numbers("columns-000002"), [5, 3, 4, 1, 6, 2]);
        assert_eq!(numbers("columns-000003"), [3, 5, 2, 4, 6, 1]);
        // A projection read whole has the order of its one file.
        let by_price: Vec<u64> = table
            .rows_of("by_price")
            .expect("rows")
            .iter()
            .map(|row| row.number)
            .collect();
        assert_eq!(by_price, [5, 3, 4, 1, 6, 2]);
    }

    #[test]
    fn rows_of_reads_rows_in_files_in_open_buckets_and_in_both() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 3, 2);
        let expected = |ids: &[(u64, i64)]| -> Vec<Row> {
            ids.iter()
                .map(|&(number, id)| row(number, [Value::Int(id), text(&format!("note {id}"))]))
                .collect()
        };

        // In an open bucket only.
        table.insert(&typed_row(50, "a", 1.0)).expect("insert");
        table.insert(&typed_row(20, "a", 1.0)).expect("insert");
        assert_eq!(table.counts(), no_select(0));
        assert_eq!(
            table.rows_of("by_id").expect("rows"),
            expected(&[(2, 20), (1, 50)])
        );

        // In a file only: the third row fills the bucket.
        table.insert(&typed_row(30, "a", 1.0)).expect("insert");
        assert_eq!(table.counts(), no_select(3));
        assert_eq!(
            table.rows_of("by_id").expect("rows"),
            expected(&[(2, 20), (3, 30), (1, 50)])
        );

        // In both, with values between those of the file.
        table.insert(&typed_row(40, "a", 1.0)).expect("insert");
        table.insert(&typed_row(10, "a", 1.0)).expect("insert");
        assert_eq!(table.counts(), no_select(3));
        assert_eq!(
            table.rows_of("by_id").expect("rows"),
            expected(&[(5, 10), (2, 20), (3, 30), (4, 40), (1, 50)])
        );

        // In several files and several open buckets.
        for id in [45, 15, 35, 25, 5, 55] {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
        }
        assert!(table.counts().column_files > 3);
        assert_eq!(
            table.rows_of("by_id").expect("rows"),
            expected(&[
                (10, 5),
                (5, 10),
                (7, 15),
                (2, 20),
                (9, 25),
                (3, 30),
                (8, 35),
                (4, 40),
                (6, 45),
                (1, 50),
                (11, 55)
            ])
        );
    }

    #[test]
    fn rows_of_an_unknown_projection_is_an_error() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = Table::create(folder.path(), typed()).expect("create");
        for name in ["by_count", "id", "", "BY_ID"] {
            let error = table.rows_of(name).expect_err("no such projection");
            assert!(
                matches!(&error, Error::UnknownProjection(unknown) if unknown == name),
                "{error:?}"
            );
        }
        assert_eq!(
            table.rows_of("by_count").expect_err("unknown").to_string(),
            "the table has no projection \"by_count\""
        );
    }

    #[test]
    fn the_two_options_at_0_are_refused_and_nothing_is_changed() {
        let zero_rows = Options {
            bucket_rows: 0,
            ..Options::default()
        };
        let zero_open = Options {
            max_open_buckets: 0,
            ..Options::default()
        };
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("table");
        let error = Table::create_with(&path, typed(), zero_rows).expect_err("0 rows");
        assert!(matches!(error, Error::ZeroBucketRows), "{error:?}");
        let error = Table::create_with(&path, typed(), zero_open).expect_err("0 open buckets");
        assert!(matches!(error, Error::ZeroMaxOpenBuckets), "{error:?}");
        assert!(!path.exists());

        Table::create(&path, typed())
            .expect("create")
            .close()
            .expect("close");
        let before = files(&path);
        let error = Table::open_with(&path, zero_rows).expect_err("0 rows");
        assert!(matches!(error, Error::ZeroBucketRows), "{error:?}");
        let error = Table::open_with(&path, zero_open).expect_err("0 open buckets");
        assert!(matches!(error, Error::ZeroMaxOpenBuckets), "{error:?}");
        assert_eq!(files(&path), before);
    }

    #[test]
    fn the_options_that_are_not_set_are_1000_rows_and_16_open_buckets() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = Table::create(folder.path(), one_projection()).expect("create");
        let mut id = 0;
        let mut insert = |count: i64| {
            for _ in 0..count {
                id += 1;
                table.insert(&[Value::Int(id), text("a")]).expect("insert");
            }
        };
        insert(999);
        assert_eq!(table.counts(), no_select(0));
        insert(1);
        assert_eq!(table.counts(), no_select(1));
        // Ascending values fill the highest range again and again, and
        // every full bucket is split until there are 16.
        insert(20_000);
        assert_eq!(table.state().projections[0].open_bucket_count(), 16);
    }

    #[test]
    fn with_one_open_bucket_no_range_is_split() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 1);
        for id in 1..=9 {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
        }
        assert_eq!(table.counts(), no_select(12));
        assert_eq!(table.state().projections[0].open_bucket_count(), 1);
        assert_eq!(table.rows_of("by_id").expect("rows").len(), 9);
    }

    /// Opens the table `typed` of a folder with buckets of `bucket_rows`
    /// rows.
    fn typed_reopened(folder: &Path, bucket_rows: usize, max_open_buckets: usize) -> Table {
        let options = Options {
            bucket_rows,
            max_open_buckets,
            ..Options::default()
        };
        Table::open_with(folder, options).expect("open")
    }

    /// The rows of every projection of a table `typed`, through `rows_of`
    /// and through `select` with no range.
    fn typed_rows(table: &Table) -> Vec<Vec<Row>> {
        [("by_id", "id"), ("by_price", "price"), ("by_name", "name")]
            .map(|(projection, indexed)| {
                let rows = table.rows_of(projection).expect("rows");
                let selected = table.select(&Query::new(indexed)).expect("select");
                assert_eq!(selected, rows, "{projection}");
                rows
            })
            .to_vec()
    }

    /// The starts of the open buckets of every projection of a list: the
    /// list with no column file.
    fn starts_of(list: &TableList) -> Vec<ProjectionList> {
        let mut projections = list.projections.clone();
        for projection in &mut projections {
            match projection {
                ProjectionList::Int(list) => list.files.clear(),
                ProjectionList::Float(list) => list.files.clear(),
                ProjectionList::Text(list) => list.files.clear(),
            }
        }
        projections
    }

    /// The list in a folder of a table `typed`.
    fn list_in(folder: &Path) -> TableList {
        read_table_list(folder, &typed())
            .expect("read the list")
            .expect("a list")
    }

    #[test]
    fn close_writes_the_list_of_a_table_with_no_row() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        typed_table(folder.path(), 2, 4).close().expect("close");
        assert_eq!(
            names(folder.path()),
            [
                "deleted-rows",
                "lock",
                "log",
                "table-description",
                "table-list"
            ]
        );
        let list = list_in(folder.path());
        assert_eq!((list.next_row, list.next_file), (1, 1));
        for projection in &list.projections {
            assert_eq!(projection.file_numbers(), Vec::<u64>::new());
        }

        let table = typed_reopened(folder.path(), 2, 4);
        assert_eq!(table.counts(), no_select(0));
        assert_eq!(typed_rows(&table), [vec![], vec![], vec![]]);
        assert_eq!(table.insert(&typed_row(1, "a", 1.0)).expect("insert"), 1);
    }

    #[test]
    fn close_writes_every_open_bucket_that_holds_rows_and_then_the_list() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 4, 3);
        // Four rows fill the one bucket of every projection, which is
        // split: the files 1 to 3. Of the next three rows one goes into
        // the lower half of `by_id` and two into the upper half.
        for id in [40, 10, 30, 20, 5, 35, 45] {
            let name = format!("name {id:02}");
            table
                .insert(&typed_row(id, &name, id as f64))
                .expect("insert");
        }
        assert_eq!(table.counts(), no_select(3));
        let rows = typed_rows(&table);
        let before = table.state().list();
        assert_eq!((before.next_row, before.next_file), (8, 4));
        table.close().expect("close");

        // Two open buckets of every projection held rows: six files more,
        // in the order of the projections, and no file is left under a
        // temporary name.
        let mut expected: Vec<String> = (1..=9).map(column_file_name).collect();
        expected.extend(
            [
                "deleted-rows",
                "lock",
                "log",
                "table-description",
                "table-list",
            ]
            .map(String::from),
        );
        assert_eq!(names(folder.path()), expected);
        assert_eq!(
            rows_of_file(&folder.path().join("columns-000004")),
            [row(5, [Value::Int(5), text("note 5")])]
        );
        assert_eq!(
            rows_of_file(&folder.path().join("columns-000005")),
            [
                row(6, [Value::Int(35), text("note 35")]),
                row(7, [Value::Int(45), text("note 45")]),
            ]
        );

        // The list has the numbers, the files of every projection with
        // their lowest and highest values, and the starts as they were: a
        // bucket that is written at a close is not split.
        let list = list_in(folder.path());
        assert_eq!((list.next_row, list.next_file), (8, 10));
        assert_eq!(starts_of(&list), starts_of(&before));
        let range = |low, high| pli_engine::Interval::new(low, high).expect("an interval");
        assert_eq!(
            list.projections[0],
            ProjectionList::Int(KeyedList {
                files: vec![(1, range(10, 40)), (4, range(5, 5)), (5, range(35, 45))],
                starts: vec![30],
            })
        );
        let numbers: Vec<Vec<u64>> = list
            .projections
            .iter()
            .map(ProjectionList::file_numbers)
            .collect();
        assert_eq!(numbers, [[1, 4, 5], [2, 6, 7], [3, 8, 9]]);

        // The table opens as it was closed.
        let table = typed_reopened(folder.path(), 4, 3);
        assert_eq!(table.state().list(), list);
        assert_eq!(table.counts(), no_select(9));
        assert_eq!(typed_rows(&table), rows);
        for projection in &table.state().projections {
            assert_eq!(projection.open_bucket_count(), 2);
        }
    }

    #[test]
    fn a_table_with_rows_only_in_files_is_closed_and_opened() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 1);
        for id in 1..=6 {
            let name = format!("name {id}");
            table
                .insert(&typed_row(id, &name, id as f64))
                .expect("insert");
        }
        // Every row is in a file: no open bucket holds one.
        assert_eq!(table.counts(), no_select(9));
        let rows = typed_rows(&table);
        let before = table.state().list();
        let files = names(folder.path());
        table.close().expect("close");
        // The close writes no column file, only the file of the deleted
        // rows and the list.
        let mut with_the_list = files.clone();
        with_the_list.push("deleted-rows".to_string());
        with_the_list.push("table-list".to_string());
        with_the_list.sort();
        assert_eq!(names(folder.path()), with_the_list);
        assert_eq!(list_in(folder.path()), before);

        let table = typed_reopened(folder.path(), 2, 1);
        assert_eq!(table.state().list(), before);
        assert_eq!(table.counts(), no_select(9));
        assert_eq!(typed_rows(&table), rows);
        // A range is answered from the files of the list, through the
        // index.
        let query = Query::new("id")
            .low(End::Included(Value::Int(3)))
            .high(End::Included(Value::Int(4)));
        let read_before = table.counts().files_read_by_select;
        let selected = table.select(&query).expect("select");
        assert_eq!(
            selected,
            [
                row(3, [Value::Int(3), text("note 3")]),
                row(4, [Value::Int(4), text("note 4")]),
            ]
        );
        // Of the three files of `by_id`, the one with the ids 3 and 4.
        assert_eq!(table.counts().files_read_by_select, read_before + 1);
    }

    #[test]
    fn a_table_with_open_buckets_that_were_split_is_closed_and_opened() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 4, 5);
        let ids = [50, 12, 87, 33, 64, 5, 91, 28, 70, 41, 19, 99, 56, 3, 77, 36];
        for id in ids {
            let name = format!("name {id:02}");
            table
                .insert(&typed_row(id, &name, id as f64 * -0.5))
                .expect("insert");
        }
        let rows = typed_rows(&table);
        let before = table.state().list();
        for projection in &table.state().projections {
            assert!(projection.open_bucket_count() > 2);
        }
        let in_files = table.counts().column_files;
        table.close().expect("close");

        let table = typed_reopened(folder.path(), 4, 5);
        let after = table.state().list();
        // The same starts, the same next row number, and the files of
        // before the close first, with their ranges.
        assert_eq!(starts_of(&after), starts_of(&before));
        assert_eq!(after.next_row, 17);
        assert!(table.counts().column_files > in_files);
        assert_eq!(after.next_file, table.counts().column_files + 1);
        assert_eq!(after, list_in(folder.path()));
        // Every row, in every projection, with its row number.
        assert_eq!(typed_rows(&table), rows);
        assert_eq!(rows[0].len(), ids.len());

        // A second close with nothing new writes the same list, and no
        // other file.
        let files = names(folder.path());
        table.close().expect("close");
        assert_eq!(names(folder.path()), files);
        assert_eq!(list_in(folder.path()), after);
    }

    #[test]
    fn rows_inserted_after_an_open_get_the_next_row_numbers() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 3, 4);
        for id in 1..=5 {
            assert_eq!(
                table.insert(&typed_row(id, "a", 1.0)).expect("insert"),
                id as u64
            );
        }
        table.close().expect("close");
        let files = column_files(folder.path());

        let table = typed_reopened(folder.path(), 3, 4);
        assert_eq!(table.insert(&typed_row(6, "b", 2.0)).expect("insert"), 6);
        let numbers = table
            .insert_rows(&[typed_row(7, "b", 2.0), typed_row(8, "b", 2.0)])
            .expect("insert");
        assert_eq!(numbers, [7, 8]);
        // The three rows filled a bucket of every projection: the files
        // get the numbers after those of before the close.
        let mut expected = files.clone();
        expected.extend((files.len() as u64 + 1..=files.len() as u64 + 3).map(column_file_name));
        assert_eq!(column_files(folder.path()), expected);
        let by_name: Vec<u64> = table
            .rows_of("by_name")
            .expect("rows")
            .iter()
            .map(|row| row.number)
            .collect();
        assert_eq!(by_name, [1, 2, 3, 4, 5, 6, 7, 8]);
        table.close().expect("close");

        // And once more, after a second close.
        let table = typed_reopened(folder.path(), 3, 4);
        assert_eq!(table.rows_of("by_id").expect("rows").len(), 8);
        assert_eq!(table.insert(&typed_row(9, "c", 3.0)).expect("insert"), 9);
    }

    #[test]
    fn a_table_that_was_never_closed_is_opened_with_the_rows_of_its_log() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        for id in 1..=5 {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
        }
        assert_eq!(table.counts(), no_select(6));
        let rows = typed_rows(&table);
        drop(table);
        // A column file that was being written, and a file of another kind.
        fs::write(folder.path().join("columns-000007.tmp"), b"half").expect("write");
        fs::write(folder.path().join("notes.txt"), b"kept").expect("write");
        assert_eq!(names(folder.path()).len(), 11);
        // The column files are in no list. The open removes them, and
        // writes them again from the rows of the log. This one it would
        // not write again.
        fs::write(folder.path().join("columns-000009"), b"in no list").expect("write");

        // A description and no list: an empty table, and then the five
        // rows of the log, each in every projection.
        let table = typed_reopened(folder.path(), 2, 4);
        let mut expected: Vec<String> = (1..=6).map(column_file_name).collect();
        expected.extend(["lock", "log", "notes.txt", "table-description"].map(String::from));
        assert_eq!(names(folder.path()), expected);
        assert_eq!(
            table.counts(),
            Counts {
                rows_from_log: 5,
                ..no_select(6)
            }
        );
        assert_eq!(typed_rows(&table), rows);
        // The row numbers go on above the highest of the log.
        assert_eq!(table.insert(&typed_row(6, "a", 1.0)).expect("insert"), 6);
        assert!(folder.path().join("columns-000007").exists());
        assert_eq!(table.rows_of("by_id").expect("rows").len(), 6);
    }

    #[test]
    fn a_table_dropped_without_a_close_opens_with_the_rows_since_its_last_close() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        for id in 1..=5 {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
        }
        table.close().expect("close");
        let closed = names(folder.path());
        let list = fs::read(folder.path().join("table-list")).expect("read");

        // Five rows more: four of them in new column files, one in memory.
        let table = typed_reopened(folder.path(), 2, 4);
        assert_eq!(table.counts().rows_from_log, 0);
        for id in 6..=10 {
            table.insert(&typed_row(id, "b", 2.0)).expect("insert");
        }
        assert!(names(folder.path()).len() > closed.len());
        let rows = typed_rows(&table);
        assert_eq!(rows[0].len(), 10);
        let counts = table.counts();
        drop(table);

        // The rows of the first close are in the column files of the list,
        // and the five rows after it come back from the log, each in every
        // projection, with its row number.
        for _ in 0..2 {
            let table = typed_reopened(folder.path(), 2, 4);
            assert_eq!(typed_rows(&table), rows);
            assert_eq!(table.counts().rows_from_log, 5);
            assert_eq!(table.counts().column_files, counts.column_files);
            // The drop wrote nothing, and neither did the open: the list
            // is the one of the close.
            assert_eq!(
                fs::read(folder.path().join("table-list")).expect("read"),
                list
            );
        }
        let table = typed_reopened(folder.path(), 2, 4);
        assert_eq!(table.insert(&typed_row(11, "c", 3.0)).expect("insert"), 11);
        table.close().expect("close");
        let table = typed_reopened(folder.path(), 2, 4);
        assert_eq!(table.counts().rows_from_log, 0);
        assert_eq!(table.rows_of("by_name").expect("rows").len(), 11);
    }

    /// A folder of a table `typed` that was closed with rows in six column
    /// files, and the leftovers of a crash next to them: a column file the
    /// list does not name, and files with temporary names.
    fn closed_with_leftovers(folder: &Path) {
        let table = typed_table(folder, 2, 4);
        for id in 1..=4 {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
        }
        table.close().expect("close");
        assert_eq!(column_files(folder).len(), 6);
        for name in [
            "columns-000007",
            "columns-000008.tmp",
            "table-list.tmp",
            "deleted-rows.tmp",
        ] {
            fs::write(folder.join(name), b"left").expect("write");
        }
    }

    /// Opens the folder of [`closed_with_leftovers`] with `bytes` as its
    /// list, and checks that the open is refused and changes no file.
    fn open_with_list(bytes: &[u8]) -> Error {
        let folder = tempfile::tempdir().expect("a temporary folder");
        closed_with_leftovers(folder.path());
        fs::write(folder.path().join("table-list"), bytes).expect("write");
        let before = files(folder.path());
        let error = Table::open(folder.path()).expect_err("a list that cannot be used");
        assert_eq!(files(folder.path()), before);
        error
    }

    /// The bytes of the list of [`closed_with_leftovers`].
    fn closed_list() -> Vec<u8> {
        let folder = tempfile::tempdir().expect("a temporary folder");
        closed_with_leftovers(folder.path());
        fs::read(folder.path().join("table-list")).expect("read")
    }

    #[test]
    fn open_refuses_a_list_that_is_cut_off_and_changes_nothing() {
        let bytes = closed_list();
        for len in [0, 1, 7, 8, 11, 12, 28, bytes.len() / 2, bytes.len() - 1] {
            let error = open_with_list(&bytes[..len]);
            assert!(
                matches!(error, Error::TableList(TableListError::Truncated)),
                "cut to {len} bytes: {error:?}"
            );
            assert_eq!(
                error.to_string(),
                "the table's list: the end of the file is cut off"
            );
        }
    }

    #[test]
    fn open_refuses_a_list_with_one_byte_changed_and_changes_nothing() {
        let bytes = closed_list();
        // A byte of the next row number, of a lowest value, and the last
        // byte.
        for at in [12, 48, bytes.len() - 1] {
            let mut changed = bytes.clone();
            changed[at] ^= 0x01;
            let error = open_with_list(&changed);
            assert!(
                matches!(error, Error::TableList(TableListError::ChecksumMismatch)),
                "byte {at}: {error:?}"
            );
            assert_eq!(
                error.to_string(),
                "the table's list: the checksum of the file does not fit its bytes"
            );
        }
    }

    #[test]
    fn open_refuses_a_list_with_a_wrong_marker_or_an_unknown_version() {
        let mut bytes = closed_list();
        bytes[..8].copy_from_slice(b"PLITABLE");
        let error = open_with_list(&bytes);
        assert!(
            matches!(error, Error::TableList(TableListError::BadMarker)),
            "{error:?}"
        );
        assert_eq!(
            error.to_string(),
            "the table's list: the file does not start with the marker PLITLIST"
        );

        let mut bytes = closed_list();
        bytes[8] = 2;
        let error = open_with_list(&bytes);
        assert!(
            matches!(error, Error::TableList(TableListError::UnknownVersion(2))),
            "{error:?}"
        );
        assert_eq!(
            error.to_string(),
            "the table's list: the file has the unknown format version 2"
        );
    }

    /// The bytes of the file of `list`.
    fn list_file_of(list: &TableList) -> Vec<u8> {
        let folder = tempfile::tempdir().expect("a temporary folder");
        write_table_list(folder.path(), list).expect("write");
        fs::read(folder.path().join("table-list")).expect("read")
    }

    #[test]
    fn open_refuses_a_list_that_does_not_fit_the_description() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        closed_with_leftovers(folder.path());
        let list = list_in(folder.path());

        // Another number of projections.
        let mut fewer = list.clone();
        fewer.projections.pop();
        let error = open_with_list(&list_file_of(&fewer));
        assert!(
            matches!(
                error,
                Error::TableList(TableListError::ProjectionCount {
                    list: 2,
                    description: 3
                })
            ),
            "{error:?}"
        );
        assert_eq!(
            error.to_string(),
            "the table's list: the list has 2 projections, \
             and the description of the table has 3"
        );

        // Starts that are not in ascending order.
        let mut unordered = list.clone();
        let ProjectionList::Float(by_price) = &mut unordered.projections[1] else {
            panic!("a float projection");
        };
        let key = |number| pli_engine::FloatKey::new(number).expect("a number");
        by_price.starts = vec![key(2.0), key(1.0)];
        let error = open_with_list(&list_file_of(&unordered));
        assert!(
            matches!(
                &error,
                Error::TableList(TableListError::StartsNotAscending { projection })
                    if projection == "by_price"
            ),
            "{error:?}"
        );

        // A lowest value above a highest: the two values of the first
        // file of `by_id`, which are 8 bytes each, change places.
        let bytes = list_file_of(&list);
        let ProjectionList::Int(by_id) = &list.projections[0] else {
            panic!("an int projection");
        };
        let (file, range) = &by_id.files[0];
        assert!(range.low() < range.high());
        let mut content = bytes[..bytes.len() - 4].to_vec();
        let (low, high) = content[48..64].split_at_mut(8);
        low.swap_with_slice(high);
        content.extend_from_slice(&pli_engine::crc32(&content).to_le_bytes());
        let error = open_with_list(&content);
        assert!(
            matches!(
                &error,
                Error::TableList(TableListError::LowAboveHigh { file: refused })
                    if refused == file
            ),
            "{error:?}"
        );

        // A column file with the number of the next one.
        let mut ahead = list.clone();
        ahead.next_file = 6;
        let error = open_with_list(&list_file_of(&ahead));
        assert!(
            matches!(
                error,
                Error::TableList(TableListError::BadFileNumber { file: 6, next: 6 })
            ),
            "{error:?}"
        );

        // The list of a table with another description.
        let other = tempfile::tempdir().expect("a temporary folder");
        Table::create(other.path(), one_projection())
            .expect("create")
            .close()
            .expect("close");
        let bytes = fs::read(other.path().join("table-list")).expect("read");
        let error = open_with_list(&bytes);
        assert!(
            matches!(
                error,
                Error::TableList(TableListError::ProjectionCount { .. })
            ),
            "{error:?}"
        );
    }

    #[test]
    fn open_refuses_a_missing_column_file_by_its_name_and_changes_nothing() {
        for missing in ["columns-000001", "columns-000005", "columns-000006"] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            closed_with_leftovers(folder.path());
            fs::remove_file(folder.path().join(missing)).expect("remove");
            let before = files(folder.path());
            for _ in 0..2 {
                let error = Table::open(folder.path()).expect_err("a missing file");
                assert!(
                    matches!(&error, Error::MissingColumnFile(name) if name == missing),
                    "{error:?}"
                );
                assert_eq!(
                    error.to_string(),
                    format!(
                        "the table's list names the column file {missing}, \
                         which is not in the folder"
                    )
                );
                assert_eq!(files(folder.path()), before);
            }
        }

        // A folder with the name of the file is no column file, and the
        // file that was being written is not the file either.
        let folder = tempfile::tempdir().expect("a temporary folder");
        closed_with_leftovers(folder.path());
        let path = folder.path().join("columns-000002");
        fs::rename(&path, folder.path().join("columns-000002.tmp")).expect("rename");
        fs::create_dir(&path).expect("make a folder");
        let error = Table::open(folder.path()).expect_err("a missing file");
        assert!(
            matches!(&error, Error::MissingColumnFile(name) if name == "columns-000002"),
            "{error:?}"
        );
        assert!(folder.path().join("columns-000002.tmp").exists());
    }

    #[test]
    fn open_removes_the_leftovers_of_a_crash() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        closed_with_leftovers(folder.path());
        fs::write(folder.path().join("table-description.tmp"), b"left").expect("write");
        fs::write(folder.path().join("notes.txt"), b"kept").expect("write");
        let list = fs::read(folder.path().join("table-list")).expect("read");

        let table = typed_reopened(folder.path(), 2, 4);
        assert_eq!(
            names(folder.path()),
            [
                "columns-000001",
                "columns-000002",
                "columns-000003",
                "columns-000004",
                "columns-000005",
                "columns-000006",
                "deleted-rows",
                "lock",
                "log",
                "notes.txt",
                "table-description",
                "table-list"
            ]
        );
        assert_eq!(table.counts(), no_select(6));
        assert_eq!(table.rows_of("by_id").expect("rows").len(), 4);
        // The number of the file that was removed is given again.
        table.insert(&typed_row(5, "a", 1.0)).expect("insert");
        table.insert(&typed_row(6, "a", 1.0)).expect("insert");
        assert!(folder.path().join("columns-000007").exists());
        assert_ne!(
            fs::read(folder.path().join("columns-000007")).expect("read"),
            b"left"
        );
        drop(table);
        assert_eq!(
            fs::read(folder.path().join("table-list")).expect("read"),
            list
        );
    }

    #[test]
    fn open_removes_only_column_files_and_no_file_with_a_near_name() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        typed_table(folder.path(), 2, 4).close().expect("close");
        // Column files, and column files that were being written.
        let removed = [
            "columns-000001",
            "columns-000002.tmp",
            "columns-123456",
            "columns-1234567",
            "columns-1234567.tmp",
        ];
        // Files that are no column files, whatever their names start with.
        let kept = [
            "columns-",
            "columns-+00004",
            "columns-0000001",
            "columns-000001.bak",
            "columns-000001.tmp.tmp",
            "columns-00001",
            "columns-notes.txt",
            "columns-٠٠٠٠٠١",
            "xcolumns-000001",
        ];
        for name in removed.iter().chain(&kept) {
            fs::write(folder.path().join(name), b"a file").expect("write");
        }
        // Folders stay, with the name of a column file too.
        let folders = ["columns-000003", "columns-000005.tmp", "columns-backup"];
        for name in folders {
            fs::create_dir(folder.path().join(name)).expect("make a folder");
            fs::write(folder.path().join(name).join("inside"), b"kept").expect("write");
        }

        let table = Table::open(folder.path()).expect("open");
        let mut expected: Vec<String> = kept
            .iter()
            .chain(&folders)
            .chain(&[
                "deleted-rows",
                "lock",
                "log",
                "table-description",
                "table-list",
            ])
            .map(|name| name.to_string())
            .collect();
        expected.sort();
        assert_eq!(names(folder.path()), expected);
        for name in kept {
            assert_eq!(fs::read(folder.path().join(name)).expect("read"), b"a file");
        }
        for name in folders {
            assert!(folder.path().join(name).join("inside").exists(), "{name}");
        }
        assert_eq!(table.counts(), no_select(0));
    }

    #[test]
    fn an_open_that_is_refused_removes_no_column_file() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 1, 1);
        table.insert(&typed_row(1, "a", 1.0)).expect("insert");
        let before = names(folder.path());
        // Three column files, the lock, the log and the description.
        assert_eq!(before.len(), 6);
        let error = Table::open(folder.path()).expect_err("the table is open");
        assert!(matches!(error, Error::InUse), "{error:?}");
        assert_eq!(names(folder.path()), before);
        assert_eq!(table.rows_of("by_id").expect("rows").len(), 1);
    }

    #[test]
    fn a_table_is_shared_between_threads() {
        fn shared<T: Send + Sync>() {}
        shared::<Table>();

        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 8, 4);
        std::thread::scope(|scope| {
            for thread in 0..4 {
                let table = &table;
                scope.spawn(move || {
                    for at in 0..50 {
                        let id = thread * 1000 + at;
                        table.insert(&typed_row(id, "a", 1.0)).expect("insert");
                        table.rows_of("by_name").expect("rows");
                    }
                });
            }
        });
        let rows = table.rows_of("by_price").expect("rows");
        // Every row has a number of its own, from 1 to 200.
        let numbers: Vec<u64> = rows.iter().map(|row| row.number).collect();
        assert_eq!(numbers, (1..=200).collect::<Vec<u64>>());
        let mut ids: Vec<i64> = table
            .rows_of("by_id")
            .expect("rows")
            .iter()
            .map(|row| match row.values[0] {
                Value::Int(id) => id,
                _ => panic!("an int"),
            })
            .collect();
        ids.dedup();
        assert_eq!(ids.len(), 200);
    }

    /// The ids of the rows of [`queried_table`], in the order they are
    /// inserted: the row with the id at place `n` has the row number
    /// `n + 1`. The ids 4 and 7 are there three times and twice.
    const QUERIED_IDS: [i64; 14] = [6, 2, 9, 4, 1, 7, 10, 4, 3, 8, 5, 7, 4, 11];

    /// The three indexed values of the row with the id `id`.
    fn queried_row(id: i64) -> Vec<Value> {
        typed_row(id, &format!("name {id:02}"), id as f64 * 0.5)
    }

    /// A table `typed` with the rows of [`QUERIED_IDS`], in buckets of
    /// `bucket_rows` rows.
    fn queried_table(folder: &Path, bucket_rows: usize) -> Table {
        let table = typed_table(folder, bucket_rows, 3);
        for id in QUERIED_IDS {
            table.insert(&queried_row(id)).expect("insert");
        }
        table
    }

    /// The row numbers of the rows of [`QUERIED_IDS`] whose id `holds`
    /// takes, in the order of the id and then of the row number.
    fn numbers_where(holds: impl Fn(i64) -> bool) -> Vec<u64> {
        let mut rows: Vec<(i64, u64)> = QUERIED_IDS
            .iter()
            .enumerate()
            .filter(|(_, &id)| holds(id))
            .map(|(at, &id)| (id, at as u64 + 1))
            .collect();
        rows.sort();
        rows.into_iter().map(|(_, number)| number).collect()
    }

    fn numbers_of(rows: &[Row]) -> Vec<u64> {
        rows.iter().map(|row| row.number).collect()
    }

    /// Which ids an end of a range lets in.
    type Takes = Box<dyn Fn(i64) -> bool>;

    /// The three kinds of one end of a range, each with what it lets in.
    type Ends = [(End, Takes); 3];

    /// The three kinds of low end at the id `id` and what each lets in,
    /// and the same for the high end. `value` makes the indexed value of
    /// an id.
    fn ends(id: i64, value: &dyn Fn(i64) -> Value) -> (Ends, Ends) {
        (
            [
                (End::Open, Box::new(|_| true)),
                (End::Included(value(id)), Box::new(move |one| one >= id)),
                (End::NotIncluded(value(id)), Box::new(move |one| one > id)),
            ],
            [
                (End::Open, Box::new(|_| true)),
                (End::Included(value(id)), Box::new(move |one| one <= id)),
                (End::NotIncluded(value(id)), Box::new(move |one| one < id)),
            ],
        )
    }

    #[test]
    fn a_range_with_each_kind_of_end_on_an_int_a_float_and_a_text_projection() {
        let by_id: &dyn Fn(i64) -> Value = &Value::Int;
        let by_price: &dyn Fn(i64) -> Value = &|id| Value::Float(id as f64 * 0.5);
        let by_name: &dyn Fn(i64) -> Value = &|id| text(&format!("name {id:02}"));
        // With buckets of 3 rows the rows are in files and in open
        // buckets, and with 1000 in one open bucket.
        for bucket_rows in [3, 1000] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let table = queried_table(folder.path(), bucket_rows);
            for (indexed, value) in [("id", by_id), ("price", by_price), ("name", by_name)] {
                let (lows, _) = ends(4, value);
                for (low, above) in &lows {
                    let (_, highs) = ends(7, value);
                    for (high, below) in &highs {
                        let query = Query::new(indexed).low(low.clone()).high(high.clone());
                        let rows = table.select(&query).expect("select");
                        assert_eq!(
                            numbers_of(&rows),
                            numbers_where(|id| above(id) && below(id)),
                            "{indexed} from {low:?} to {high:?}, buckets of {bucket_rows}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn the_answer_has_the_row_number_and_the_values_in_the_order_of_the_indexed_value() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = queried_table(folder.path(), 3);
        let query = Query::new("id")
            .low(End::Included(Value::Int(3)))
            .high(End::NotIncluded(Value::Int(6)));
        assert_eq!(
            table.select(&query).expect("select"),
            [
                row(9, [Value::Int(3), text("note 3")]),
                row(4, [Value::Int(4), text("note 4")]),
                row(8, [Value::Int(4), text("note 4")]),
                row(13, [Value::Int(4), text("note 4")]),
                row(11, [Value::Int(5), text("note 5")]),
            ]
        );
        // All columns of the projection in its order, which is not the
        // order of the table.
        let query = Query::new("price")
            .low(End::NotIncluded(Value::Float(4.5)))
            .high(End::Open);
        assert_eq!(
            table.select(&query).expect("select"),
            [
                row(7, [Value::Int(100), Value::Float(5.0)]),
                row(14, [Value::Int(110), Value::Float(5.5)]),
            ]
        );
        let query = Query::new("name").high(End::Included(text("name 02")));
        assert_eq!(
            table.select(&query).expect("select"),
            [row(5, [text("name 01")]), row(2, [text("name 02")])]
        );
    }

    #[test]
    fn a_range_of_one_value_has_all_the_rows_with_that_value() {
        for bucket_rows in [3, 1000] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let table = queried_table(folder.path(), bucket_rows);
            let one_value = |indexed: &str, value: Value| {
                let query = Query::new(indexed)
                    .low(End::Included(value.clone()))
                    .high(End::Included(value));
                numbers_of(&table.select(&query).expect("select"))
            };
            assert_eq!(one_value("id", Value::Int(4)), [4, 8, 13]);
            assert_eq!(one_value("price", Value::Float(2.0)), [4, 8, 13]);
            assert_eq!(one_value("name", text("name 07")), [6, 12]);
        }
    }

    #[test]
    fn a_range_that_holds_no_row_gives_an_empty_answer() {
        for bucket_rows in [3, 1000] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let table = queried_table(folder.path(), bucket_rows);
            let queries = [
                // Below all rows, above all rows, and between two rows.
                Query::new("id").high(End::NotIncluded(Value::Int(1))),
                Query::new("id").low(End::NotIncluded(Value::Int(11))),
                Query::new("id").low(End::Included(Value::Int(100))),
                Query::new("price")
                    .low(End::NotIncluded(Value::Float(2.0)))
                    .high(End::NotIncluded(Value::Float(2.5))),
                Query::new("price").high(End::Included(Value::Float(f64::NEG_INFINITY))),
                Query::new("name")
                    .low(End::Included(text("name 025")))
                    .high(End::Included(text("name 029"))),
                Query::new("name").high(End::Included(text(""))),
            ];
            for query in queries {
                assert_eq!(table.select(&query).expect("select"), [], "{query:?}");
            }
        }
    }

    #[test]
    fn the_low_end_above_the_high_end_gives_an_empty_answer_and_reads_no_file() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = queried_table(folder.path(), 3);
        assert!(table.counts().column_files > 3);
        let queries = [
            Query::new("id")
                .low(End::Included(Value::Int(7)))
                .high(End::Included(Value::Int(4))),
            Query::new("id")
                .low(End::NotIncluded(Value::Int(5)))
                .high(End::NotIncluded(Value::Int(4))),
            Query::new("price")
                .low(End::Included(Value::Float(f64::INFINITY)))
                .high(End::Included(Value::Float(f64::NEG_INFINITY))),
            Query::new("name")
                .low(End::Included(text("name 07")))
                .high(End::Included(text("name 04"))),
            // One value that is not included holds no row either.
            Query::new("id")
                .low(End::Included(Value::Int(4)))
                .high(End::NotIncluded(Value::Int(4))),
            Query::new("id")
                .low(End::NotIncluded(Value::Int(4)))
                .high(End::Included(Value::Int(4))),
        ];
        for query in queries {
            assert_eq!(table.select(&query).expect("select"), [], "{query:?}");
        }
        assert_eq!(table.counts().files_read_by_select, 0);
        assert_eq!(table.counts().column_bytes_read_by_select, 0);
    }

    #[test]
    fn the_named_columns_are_in_the_order_they_were_named() {
        for bucket_rows in [3, 1000] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let table = queried_table(folder.path(), bucket_rows);
            let range = Query::new("price")
                .low(End::Included(Value::Float(0.5)))
                .high(End::Included(Value::Float(1.0)));
            // Another order than the projection has them.
            let query = range.clone().columns(["price", "count"]);
            assert_eq!(
                table.select(&query).expect("select"),
                [
                    row(5, [Value::Float(0.5), Value::Int(10)]),
                    row(2, [Value::Float(1.0), Value::Int(20)]),
                ]
            );
            // The indexed column left out: the rows are still those of
            // the range, in the order of the indexed value.
            let query = range.clone().columns(["count"]);
            assert_eq!(
                table.select(&query).expect("select"),
                [row(5, [Value::Int(10)]), row(2, [Value::Int(20)])]
            );
            let query = Query::new("id")
                .low(End::Included(Value::Int(10)))
                .columns(["note"]);
            assert_eq!(
                table.select(&query).expect("select"),
                [row(7, [text("note 10")]), row(14, [text("note 11")])]
            );
            // The indexed column alone, a column twice, and no column.
            let query = range.clone().columns(["price"]);
            assert_eq!(
                table.select(&query).expect("select"),
                [row(5, [Value::Float(0.5)]), row(2, [Value::Float(1.0)])]
            );
            let query = range.clone().columns(["count", "price", "count"]);
            assert_eq!(
                table.select(&query).expect("select"),
                [
                    row(5, [Value::Int(10), Value::Float(0.5), Value::Int(10)]),
                    row(2, [Value::Int(20), Value::Float(1.0), Value::Int(20)]),
                ]
            );
            let query = range.columns(Vec::<String>::new());
            assert_eq!(
                table.select(&query).expect("select"),
                [row(5, []), row(2, [])]
            );
        }
    }

    #[test]
    fn a_column_with_missing_values_is_in_the_answer() {
        // In open buckets, and in column files.
        for bucket_rows in [1000, 2] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let table = typed_table(folder.path(), bucket_rows, 4);
            for id in 1..=6 {
                let mut values = typed_row(id, "a", id as f64);
                if id % 2 == 0 {
                    values[3] = Value::Missing;
                    values[4] = Value::Missing;
                }
                table.insert(&values).expect("insert");
            }
            let query = Query::new("id")
                .low(End::Included(Value::Int(2)))
                .high(End::Included(Value::Int(4)));
            assert_eq!(
                table.select(&query).expect("select"),
                [
                    row(2, [Value::Int(2), Value::Missing]),
                    row(3, [Value::Int(3), text("note 3")]),
                    row(4, [Value::Int(4), Value::Missing]),
                ]
            );
            let query = Query::new("price")
                .low(End::NotIncluded(Value::Float(3.0)))
                .columns(["count"]);
            assert_eq!(
                table.select(&query).expect("select"),
                [
                    row(4, [Value::Missing]),
                    row(5, [Value::Int(50)]),
                    row(6, [Value::Missing]),
                ]
            );
        }
    }

    #[test]
    fn each_refused_query_has_its_message_and_reads_no_file() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = queried_table(folder.path(), 3);
        let unknown = |column: &str| QueryError::UnknownColumn(column.to_string());
        let wrong_type = |end, column: &str, column_type, value_type| QueryError::WrongEndType {
            end,
            column: column.to_string(),
            column_type,
            value_type,
        };
        let refused = [
            (
                Query::new("size"),
                unknown("size"),
                "the table has no column \"size\"",
            ),
            (
                // The name of a projection is not the name of a column.
                Query::new("by_id"),
                unknown("by_id"),
                "the table has no column \"by_id\"",
            ),
            (
                Query::new("id").columns(["note", "size"]),
                unknown("size"),
                "the table has no column \"size\"",
            ),
            (
                Query::new("note"),
                QueryError::NotIndexed {
                    column: "note".to_string(),
                    projection: "by_id".to_string(),
                    indexed: "id".to_string(),
                },
                "the column \"note\" is not the indexed column of a projection: \
                 it is in the projection \"by_id\", whose indexed column is \"id\"",
            ),
            (
                Query::new("count").columns(["price"]),
                QueryError::NotIndexed {
                    column: "count".to_string(),
                    projection: "by_price".to_string(),
                    indexed: "price".to_string(),
                },
                "the column \"count\" is not the indexed column of a projection: \
                 it is in the projection \"by_price\", whose indexed column is \"price\"",
            ),
            (
                Query::new("id").columns(["id", "count"]),
                QueryError::OtherProjection {
                    column: "count".to_string(),
                    projection: "by_price".to_string(),
                    queried: "by_id".to_string(),
                },
                "the column \"count\" is in the projection \"by_price\", \
                 and the query is on the projection \"by_id\"",
            ),
            (
                // The indexed column of another projection is one too.
                Query::new("price").columns(["name"]),
                QueryError::OtherProjection {
                    column: "name".to_string(),
                    projection: "by_name".to_string(),
                    queried: "by_price".to_string(),
                },
                "the column \"name\" is in the projection \"by_name\", \
                 and the query is on the projection \"by_price\"",
            ),
            (
                Query::new("id").low(End::Included(text("4"))),
                wrong_type(RangeEnd::Low, "id", ColumnType::Int, ColumnType::Text),
                "the indexed column \"id\" is of the type int, \
                 and the low end of the range is of the type text",
            ),
            (
                Query::new("price").high(End::NotIncluded(Value::Int(4))),
                wrong_type(RangeEnd::High, "price", ColumnType::Float, ColumnType::Int),
                "the indexed column \"price\" is of the type float, \
                 and the high end of the range is of the type int",
            ),
            (
                Query::new("name")
                    .low(End::Included(text("a")))
                    .high(End::Included(Value::Float(1.0))),
                wrong_type(RangeEnd::High, "name", ColumnType::Text, ColumnType::Float),
                "the indexed column \"name\" is of the type text, \
                 and the high end of the range is of the type float",
            ),
            (
                Query::new("id").low(End::NotIncluded(Value::Missing)),
                QueryError::MissingEnd { end: RangeEnd::Low },
                "the low end of the range is a missing value",
            ),
            (
                Query::new("name").high(End::Included(Value::Missing)),
                QueryError::MissingEnd {
                    end: RangeEnd::High,
                },
                "the high end of the range is a missing value",
            ),
            (
                Query::new("price").low(End::Included(Value::Float(f64::NAN))),
                QueryError::NotANumberEnd { end: RangeEnd::Low },
                "the low end of the range is \"not a number\"",
            ),
            (
                Query::new("price").high(End::NotIncluded(Value::Float(f64::NAN))),
                QueryError::NotANumberEnd {
                    end: RangeEnd::High,
                },
                "the high end of the range is \"not a number\"",
            ),
        ];
        let mut messages = Vec::new();
        for (query, expected, message) in refused {
            let error = table.select(&query).expect_err("a refused query");
            assert_eq!(
                error.to_string(),
                format!("the query is refused: {message}")
            );
            let Error::Query(error) = error else {
                panic!("{error:?}");
            };
            assert_eq!(error, expected, "{query:?}");
            messages.push(message);
        }
        // Each kind of refused query has a message of its own.
        messages.sort();
        messages.dedup();
        assert!(messages.len() >= 12, "{messages:?}");
        assert_eq!(table.counts().files_read_by_select, 0);
        assert_eq!(table.counts().column_bytes_read_by_select, 0);
    }

    #[test]
    fn select_reads_rows_in_open_buckets_in_files_and_in_both() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 3, 2);
        let all = Query::new("id");
        let from_20_to_40 = Query::new("id")
            .low(End::Included(Value::Int(20)))
            .high(End::Included(Value::Int(40)));
        let expected = |ids: &[(u64, i64)]| -> Vec<Row> {
            ids.iter()
                .map(|&(number, id)| row(number, [Value::Int(id), text(&format!("note {id}"))]))
                .collect()
        };

        // In an open bucket only: no file is there to be read.
        table.insert(&typed_row(50, "a", 1.0)).expect("insert");
        table.insert(&typed_row(20, "a", 1.0)).expect("insert");
        assert_eq!(table.counts().column_files, 0);
        assert_eq!(
            table.select(&all).expect("select"),
            expected(&[(2, 20), (1, 50)])
        );
        assert_eq!(
            table.select(&from_20_to_40).expect("select"),
            expected(&[(2, 20)])
        );
        assert_eq!(table.counts().files_read_by_select, 0);

        // In a file only: the third row fills the bucket.
        table.insert(&typed_row(30, "a", 1.0)).expect("insert");
        assert_eq!(table.counts().column_files, 3);
        assert_eq!(table.state().projections[0].room(), 3);
        assert_eq!(
            table.select(&all).expect("select"),
            expected(&[(2, 20), (3, 30), (1, 50)])
        );
        assert_eq!(
            table.select(&from_20_to_40).expect("select"),
            expected(&[(2, 20), (3, 30)])
        );
        assert_eq!(table.counts().files_read_by_select, 2);

        // In both, with values between those of the file.
        table.insert(&typed_row(40, "a", 1.0)).expect("insert");
        table.insert(&typed_row(10, "a", 1.0)).expect("insert");
        assert_eq!(table.counts().column_files, 3);
        assert_eq!(
            table.select(&all).expect("select"),
            expected(&[(5, 10), (2, 20), (3, 30), (4, 40), (1, 50)])
        );
        assert_eq!(
            table.select(&from_20_to_40).expect("select"),
            expected(&[(2, 20), (3, 30), (4, 40)])
        );
        // A range with rows in the open buckets only, between the values
        // of the file: the file is opened, and has no row of the range.
        let query = Query::new("id")
            .low(End::Included(Value::Int(35)))
            .high(End::Included(Value::Int(45)));
        assert_eq!(table.select(&query).expect("select"), expected(&[(4, 40)]));

        // In several files and several open buckets.
        for id in [45, 15, 35, 25, 5, 55] {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
        }
        assert!(table.counts().column_files > 3);
        assert_eq!(
            table.select(&from_20_to_40).expect("select"),
            expected(&[(2, 20), (9, 25), (3, 30), (8, 35), (4, 40)])
        );
    }

    #[test]
    fn rows_of_gives_the_rows_of_a_select_with_no_range_and_no_named_columns() {
        for bucket_rows in [3, 1000] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let table = queried_table(folder.path(), bucket_rows);
            for (projection, indexed) in
                [("by_id", "id"), ("by_price", "price"), ("by_name", "name")]
            {
                let rows = table.rows_of(projection).expect("rows");
                assert_eq!(rows.len(), QUERIED_IDS.len());
                assert_eq!(table.select(&Query::new(indexed)).expect("select"), rows);
            }
        }
        // And of a table with no row.
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = Table::create(folder.path(), typed()).expect("create");
        assert_eq!(table.select(&Query::new("name")).expect("select"), []);
    }

    /// A table of one projection with four columns, indexed on `id`, and
    /// three column files with the ids 1 to 4, 5 to 8 and 9 to 12. The ids
    /// 13 and 14 are in an open bucket.
    fn three_files(folder: &Path) -> Table {
        let description = Description::new(
            [
                TableColumn::new("note", ColumnType::Text),
                TableColumn::new("id", ColumnType::Int),
                TableColumn::new("price", ColumnType::Float),
                TableColumn::new("long", ColumnType::Text),
            ],
            [Projection::new(
                "all",
                ["note", "id", "price", "long"],
                "id",
            )],
        )
        .expect("a description");
        let options = Options {
            bucket_rows: 4,
            max_open_buckets: 1,
            ..Options::default()
        };
        let table = Table::create_with(folder, description, options).expect("create");
        for id in 1..=14 {
            let values = [
                text(&format!("note {id}")),
                Value::Int(id),
                Value::Float(id as f64),
                text(&"long ".repeat(40)),
            ];
            table.insert(&values).expect("insert");
        }
        assert_eq!(table.counts(), no_select(3));
        table
    }

    /// The bytes that are read from a column file when it is opened and
    /// the columns at `columns` are read, and the row numbers with
    /// `row_numbers`.
    fn bytes_of_parts(path: &Path, row_numbers: bool, columns: &[usize]) -> u64 {
        let mut file = open_column_file(path).expect("open the column file");
        if row_numbers {
            file.read_row_numbers().expect("the row numbers");
        }
        for &position in columns {
            file.read_column(position).expect("a column");
        }
        file.bytes_read()
    }

    #[test]
    fn a_query_that_reads_one_file_of_several_counts_that_file_and_its_bytes() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = three_files(folder.path());
        assert_eq!(table.state().projections[0].indexed_position(), 1);
        let second = folder.path().join("columns-000002");

        let query = Query::new("id")
            .low(End::Included(Value::Int(6)))
            .high(End::Included(Value::Int(7)))
            .columns(["price"]);
        assert_eq!(
            table.select(&query).expect("select"),
            [row(6, [Value::Float(6.0)]), row(7, [Value::Float(7.0)])]
        );
        // The one file whose range overlaps the range was opened, and of
        // it the indexed column, the row numbers and the named column were
        // read: not the two text columns.
        let counts = table.counts();
        assert_eq!(counts.column_files, 3);
        assert_eq!(counts.files_read_by_select, 1);
        let read = bytes_of_parts(&second, true, &[1, 2]);
        assert_eq!(counts.column_bytes_read_by_select, read);
        let whole = fs::metadata(&second).expect("the file").len();
        assert_eq!(bytes_of_parts(&second, true, &[0, 1, 2, 3]), whole);
        assert!(read < whole / 2, "{read} of {whole}");

        // The counts go up with every query. This one names the indexed
        // column alone, which is read once.
        let query = query.columns(["id", "id"]);
        assert_eq!(table.select(&query).expect("select").len(), 2);
        let counts = table.counts();
        assert_eq!(counts.files_read_by_select, 2);
        assert_eq!(
            counts.column_bytes_read_by_select,
            read + bytes_of_parts(&second, true, &[1])
        );
    }

    #[test]
    fn of_a_file_with_no_row_in_the_range_only_the_indexed_column_is_read() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 3, 1);
        // The file of `by_id` has the ids 10, 20 and 40.
        for id in [10, 40, 20] {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
        }
        assert_eq!(table.counts(), no_select(3));
        let query = Query::new("id")
            .low(End::Included(Value::Int(25)))
            .high(End::Included(Value::Int(35)));
        assert_eq!(table.select(&query).expect("select"), []);
        let counts = table.counts();
        assert_eq!(counts.files_read_by_select, 1);
        assert_eq!(
            counts.column_bytes_read_by_select,
            bytes_of_parts(&folder.path().join("columns-000001"), false, &[0])
        );
    }

    #[test]
    fn select_opens_only_the_files_whose_range_overlaps_the_range() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = three_files(folder.path());
        let files_read = |query: Query, rows: usize| {
            let before = table.counts().files_read_by_select;
            assert_eq!(
                table.select(&query).expect("select").len(),
                rows,
                "{query:?}"
            );
            table.counts().files_read_by_select - before
        };
        let int = Value::Int;
        assert_eq!(files_read(Query::new("id"), 14), 3);
        assert_eq!(
            files_read(Query::new("id").high(End::Included(int(4))), 4),
            1
        );
        assert_eq!(
            files_read(Query::new("id").high(End::Included(int(5))), 5),
            2
        );
        assert_eq!(
            files_read(Query::new("id").low(End::Included(int(8))), 7),
            2
        );
        // A file that only touches an end that is not included is not
        // opened.
        assert_eq!(
            files_read(Query::new("id").high(End::NotIncluded(int(5))), 4),
            1
        );
        assert_eq!(
            files_read(Query::new("id").low(End::NotIncluded(int(8))), 6),
            1
        );
        // Ranges outside the values of all files: the rows of the open
        // bucket are found, and no file is opened.
        assert_eq!(
            files_read(Query::new("id").low(End::Included(int(13))), 2),
            0
        );
        assert_eq!(
            files_read(Query::new("id").high(End::Included(int(0))), 0),
            0
        );
        assert_eq!(
            files_read(
                Query::new("id")
                    .low(End::Included(int(2)))
                    .high(End::Included(int(3))),
                2
            ),
            1
        );
    }

    #[test]
    fn select_fails_when_a_column_file_cannot_be_read() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = three_files(folder.path());
        fs::write(folder.path().join("columns-000002"), b"not a column file").expect("write");
        let query = Query::new("id").low(End::Included(Value::Int(6)));
        let error = table.select(&query).expect_err("a damaged file");
        assert!(matches!(error, Error::ColumnFile(_)), "{error:?}");
        // A query that does not need the file is answered.
        let query = Query::new("id").high(End::Included(Value::Int(3)));
        assert_eq!(table.select(&query).expect("select").len(), 3);
    }

    /// The length of an empty log: its header.
    const EMPTY_LOG_LEN: u64 = 13;

    /// The records in the log of a table folder.
    fn logged(folder: &Path) -> Vec<LogRecord<u64>> {
        let contents = read_log::<u64>(folder.join("log")).expect("read the log");
        assert!(!contents.damaged_end);
        contents.records
    }

    /// A row of [`condition_table`]: its id, and its values of the columns
    /// `count`, `weight` and `tag`, with `None` for a missing one.
    type ConditionRow = (i64, Option<i64>, Option<f64>, Option<&'static str>);

    /// The rows of [`condition_table`], in the order they are inserted:
    /// the row at place `n` has the row number `n + 1`. Rows 3, 4, 5 and 9
    /// have missing values, and rows 2 and 12 have a `weight` of `-0.0`.
    const CONDITION_ROWS: [ConditionRow; 14] = [
        (6, Some(2), Some(1.5), Some("b")),
        (2, Some(5), Some(-0.0), Some("a")),
        (9, None, Some(0.0), Some("")),
        (4, Some(2), None, Some("ab")),
        (1, Some(-3), Some(2.5), None),
        (7, Some(5), Some(1.5), Some("B")),
        (10, Some(0), Some(f64::INFINITY), Some("b")),
        (4, Some(7), Some(-2.0), Some("c")),
        (3, None, None, None),
        (8, Some(2), Some(0.0), Some("a")),
        (5, Some(9), Some(1.5), Some("ab")),
        (7, Some(2), Some(-0.0), Some("b")),
        (4, Some(5), Some(3.0), Some("\u{e9}")),
        (11, Some(2), Some(1.5), Some("b")),
    ];

    /// A table with the rows of [`CONDITION_ROWS`], in buckets of
    /// `bucket_rows` rows. Its projection `by_id` has an `int`, a `float`
    /// and a `text` column that are not indexed; `by_price` is indexed on
    /// a `float`, half the id, and `by_name` on a `text`.
    fn condition_table(folder: &Path, bucket_rows: usize) -> Table {
        let description = Description::new(
            [
                TableColumn::new("id", ColumnType::Int),
                TableColumn::new("count", ColumnType::Int),
                TableColumn::new("weight", ColumnType::Float),
                TableColumn::new("tag", ColumnType::Text),
                TableColumn::new("price", ColumnType::Float),
                TableColumn::new("name", ColumnType::Text),
            ],
            [
                Projection::new("by_id", ["tag", "id", "count", "weight"], "id"),
                Projection::new("by_price", ["price"], "price"),
                Projection::new("by_name", ["name"], "name"),
            ],
        )
        .expect("a description");
        let options = Options {
            bucket_rows,
            max_open_buckets: 3,
            ..Options::default()
        };
        let table = Table::create_with(folder, description, options).expect("create");
        for (id, count, weight, tag) in CONDITION_ROWS {
            let values = [
                Value::Int(id),
                count.map_or(Value::Missing, Value::Int),
                weight.map_or(Value::Missing, Value::Float),
                tag.map_or(Value::Missing, text),
                Value::Float(id as f64 * 0.5),
                text(&format!("name {id:02}")),
            ];
            table.insert(&values).expect("insert");
        }
        if bucket_rows == 3 {
            // Rows are in column files, and 14 rows do not fill buckets
            // of 3 rows, so rows are in open buckets too.
            assert!(table.counts().column_files >= 3);
            assert!(table.state().projections[0].room() < 3);
        } else {
            assert_eq!(table.counts().column_files, 0);
        }
        table
    }

    /// The row numbers of the rows of [`CONDITION_ROWS`] that `passes`
    /// takes, in the order of the id and then of the row number.
    fn condition_numbers(passes: impl Fn(&ConditionRow) -> bool) -> Vec<u64> {
        let mut rows: Vec<(i64, u64)> = CONDITION_ROWS
            .iter()
            .enumerate()
            .filter(|(_, row)| passes(row))
            .map(|(at, row)| (row.0, at as u64 + 1))
            .collect();
        rows.sort();
        rows.into_iter().map(|(_, number)| number).collect()
    }

    /// Whether a comparison holds for this order of the value of a column
    /// and the value of a condition.
    type Holds = fn(Ordering) -> bool;

    /// The five comparisons, each with the orders it holds for.
    fn comparisons() -> [(Comparison, Holds); 5] {
        [
            (Comparison::Equal, Ordering::is_eq),
            (Comparison::Less, Ordering::is_lt),
            (Comparison::LessOrEqual, Ordering::is_le),
            (Comparison::Greater, Ordering::is_gt),
            (Comparison::GreaterOrEqual, Ordering::is_ge),
        ]
    }

    fn selected(table: &Table, query: &Query) -> Vec<u64> {
        numbers_of(&table.select(query).expect("select"))
    }

    #[test]
    fn each_of_the_five_comparisons_on_an_int_a_float_and_a_text_column() {
        // With buckets of 3 rows the rows are in column files and in open
        // buckets, and with buckets of 1000 rows in open buckets only.
        for bucket_rows in [3, 1000] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let table = condition_table(folder.path(), bucket_rows);
            let mut with_rows = 0;
            for (comparison, holds) in comparisons() {
                for with in [2, 5, -3, 100] {
                    let query = Query::new("id").condition("count", comparison, Value::Int(with));
                    let expected =
                        condition_numbers(|row| row.1.is_some_and(|count| holds(count.cmp(&with))));
                    assert_eq!(selected(&table, &query), expected, "{query:?}");
                    with_rows += usize::from(!expected.is_empty());
                }
                for with in [1.5, 0.0, -0.0, 99.0, f64::NEG_INFINITY] {
                    let query =
                        Query::new("id").condition("weight", comparison, Value::Float(with));
                    let expected = condition_numbers(|row| {
                        row.2.is_some_and(|weight| {
                            holds(weight.partial_cmp(&with).expect("two numbers"))
                        })
                    });
                    assert_eq!(selected(&table, &query), expected, "{query:?}");
                    with_rows += usize::from(!expected.is_empty());
                }
                for with in ["b", "ab", "", "zz"] {
                    let query = Query::new("id").condition("tag", comparison, text(with));
                    let expected = condition_numbers(|row| {
                        row.3
                            .is_some_and(|tag| holds(tag.as_bytes().cmp(with.as_bytes())))
                    });
                    assert_eq!(selected(&table, &query), expected, "{query:?}");
                    with_rows += usize::from(!expected.is_empty());
                }
            }
            assert!(with_rows > 40, "{with_rows}");

            // Some of them once more, with the row numbers written out.
            let equal =
                |column: &str, value| Query::new("id").condition(column, Comparison::Equal, value);
            assert_eq!(
                selected(&table, &equal("count", Value::Int(2))),
                [4, 1, 12, 10, 14]
            );
            // The two zeros are equal, whichever one is asked for.
            for zero in [0.0, -0.0] {
                assert_eq!(
                    selected(&table, &equal("weight", Value::Float(zero))),
                    [2, 12, 10, 3]
                );
            }
            // A text is compared by its bytes: "B" and the empty text are
            // below "b", and a letter outside ASCII is above "c".
            let query = Query::new("id").condition("tag", Comparison::Less, text("b"));
            assert_eq!(selected(&table, &query), [2, 4, 11, 6, 10, 3]);
            let query = Query::new("id").condition("tag", Comparison::Greater, text("c"));
            assert_eq!(selected(&table, &query), [13]);
        }
    }

    #[test]
    fn a_row_with_a_missing_value_passes_no_condition_on_that_column() {
        for bucket_rows in [3, 1000] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let table = condition_table(folder.path(), bucket_rows);
            // With no condition the rows with missing values are there.
            assert_eq!(
                selected(&table, &Query::new("id")),
                [5, 2, 9, 4, 8, 13, 11, 1, 6, 12, 10, 3, 7, 14]
            );
            // Every count there is passes these two conditions, and the
            // rows 3 and 9, which have none, do not.
            let with_a_count = [5, 2, 4, 8, 13, 11, 1, 6, 12, 10, 7, 14];
            let query = Query::new("id").condition(
                "count",
                Comparison::GreaterOrEqual,
                Value::Int(i64::MIN),
            );
            assert_eq!(selected(&table, &query), with_a_count);
            let query =
                Query::new("id").condition("count", Comparison::LessOrEqual, Value::Int(i64::MAX));
            assert_eq!(selected(&table, &query), with_a_count);
            // The same for the float and the text column, whose lowest
            // values are these.
            let query = Query::new("id").condition(
                "weight",
                Comparison::GreaterOrEqual,
                Value::Float(f64::NEG_INFINITY),
            );
            assert_eq!(
                selected(&table, &query),
                [5, 2, 8, 13, 11, 1, 6, 12, 10, 3, 7, 14]
            );
            let query = Query::new("id").condition("tag", Comparison::GreaterOrEqual, text(""));
            assert_eq!(
                selected(&table, &query),
                [2, 4, 8, 13, 11, 1, 6, 12, 10, 3, 7, 14]
            );
            // Whatever the comparison is, no row of an answer has a
            // missing value in the column of the condition.
            let conditions = [
                ("count", 2, Value::Int(2)),
                ("weight", 3, Value::Float(1.5)),
                ("tag", 0, text("b")),
            ];
            for (comparison, _) in comparisons() {
                for (column, position, value) in conditions.clone() {
                    let query = Query::new("id").condition(column, comparison, value);
                    let rows = table.select(&query).expect("select");
                    assert!(!rows.is_empty(), "{query:?}");
                    for row in rows {
                        assert_ne!(row.values[position], Value::Missing, "{query:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn a_row_is_in_the_answer_only_when_it_passes_every_condition() {
        for bucket_rows in [3, 1000] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let table = condition_table(folder.path(), bucket_rows);

            // Two conditions on two columns. The answer has all columns
            // of the projection, in its order.
            let query = Query::new("id")
                .condition("count", Comparison::Equal, Value::Int(2))
                .condition("tag", Comparison::Equal, text("b"));
            let expected = |number, id, weight| {
                let values = [
                    text("b"),
                    Value::Int(id),
                    Value::Int(2),
                    Value::Float(weight),
                ];
                row(number, values)
            };
            assert_eq!(
                table.select(&query).expect("select"),
                [
                    expected(1, 6, 1.5),
                    expected(12, 7, -0.0),
                    expected(14, 11, 1.5)
                ]
            );
            // Three conditions on three columns.
            let query = query.condition("weight", Comparison::Greater, Value::Float(0.0));
            assert_eq!(selected(&table, &query), [1, 14]);

            // Two conditions on one column: a count between 2 and 9,
            // without the two.
            let query = Query::new("id")
                .condition("count", Comparison::Greater, Value::Int(2))
                .condition("count", Comparison::Less, Value::Int(9));
            assert_eq!(selected(&table, &query), [2, 8, 13, 6]);
            // Two on one column that no value passes together.
            let query = Query::new("id")
                .condition("count", Comparison::Less, Value::Int(2))
                .condition("count", Comparison::Greater, Value::Int(5));
            assert_eq!(table.select(&query).expect("select"), []);

            // A range and a condition: the ids 4 to 7 with a count of 2.
            let query = Query::new("id")
                .low(End::Included(Value::Int(4)))
                .high(End::Included(Value::Int(7)))
                .condition("count", Comparison::Equal, Value::Int(2));
            assert_eq!(selected(&table, &query), [4, 1, 12]);

            // A condition that no row passes, alone and with a range.
            let query = Query::new("id").condition("count", Comparison::Greater, Value::Int(100));
            assert_eq!(table.select(&query).expect("select"), []);
            let query = Query::new("id")
                .high(End::NotIncluded(Value::Int(9)))
                .condition("tag", Comparison::Equal, text("none"));
            assert_eq!(table.select(&query).expect("select"), []);
        }
    }

    #[test]
    fn a_condition_may_name_the_indexed_column() {
        for bucket_rows in [3, 1000] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let table = condition_table(folder.path(), bucket_rows);
            let query = Query::new("id").condition("id", Comparison::GreaterOrEqual, Value::Int(7));
            assert_eq!(selected(&table, &query), [6, 12, 10, 3, 7, 14]);
            let query = Query::new("id").condition("id", Comparison::Equal, Value::Int(4));
            assert_eq!(selected(&table, &query), [4, 8, 13]);
            // With a range on the same column, and with a condition on
            // another column.
            let query = Query::new("id")
                .low(End::Included(Value::Int(4)))
                .condition("id", Comparison::Less, Value::Int(8))
                .condition("count", Comparison::Equal, Value::Int(5));
            assert_eq!(selected(&table, &query), [13, 6]);
            // On an indexed `float` and on an indexed `text` column.
            let query =
                Query::new("price").condition("price", Comparison::LessOrEqual, Value::Float(1.0));
            assert_eq!(selected(&table, &query), [5, 2]);
            let query = Query::new("name").condition("name", Comparison::Greater, text("name 09"));
            assert_eq!(selected(&table, &query), [7, 14]);
        }
    }

    #[test]
    fn a_column_that_only_a_condition_names_is_not_in_the_answer() {
        for bucket_rows in [3, 1000] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let table = condition_table(folder.path(), bucket_rows);
            let query = Query::new("id").columns(["tag"]).condition(
                "count",
                Comparison::Equal,
                Value::Int(9),
            );
            assert_eq!(
                table.select(&query).expect("select"),
                [row(11, [text("ab")])]
            );
            // A column that a condition and the answer name is in it.
            let query = query.columns(["weight", "count"]);
            assert_eq!(
                table.select(&query).expect("select"),
                [row(11, [Value::Float(1.5), Value::Int(9)])]
            );
            // An answer with no columns has the row numbers alone.
            let query = query.columns(Vec::<String>::new());
            assert_eq!(table.select(&query).expect("select"), [row(11, [])]);
        }
    }

    #[test]
    fn each_refused_condition_has_its_message_and_select_and_delete_refuse_it() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = condition_table(folder.path(), 3);
        let one =
            |column: &str, value| Query::new("id").condition(column, Comparison::Equal, value);
        let other_projection =
            |column: &str, projection: &str, queried: &str| QueryError::ConditionOtherProjection {
                column: column.to_string(),
                projection: projection.to_string(),
                queried: queried.to_string(),
            };
        let wrong_type = |column: &str, column_type, value_type| QueryError::WrongConditionType {
            column: column.to_string(),
            column_type,
            value_type,
        };
        let refused = [
            (
                one("size", Value::Int(1)),
                QueryError::UnknownConditionColumn("size".to_string()),
                "a condition names the column \"size\", and the table has no such column",
            ),
            (
                // The name of a projection is not the name of a column.
                one("by_id", Value::Int(1)),
                QueryError::UnknownConditionColumn("by_id".to_string()),
                "a condition names the column \"by_id\", and the table has no such column",
            ),
            (
                one("price", Value::Float(1.0)),
                other_projection("price", "by_price", "by_id"),
                "a condition names the column \"price\", which is in the projection \
                 \"by_price\", and the query is on the projection \"by_id\"",
            ),
            (
                Query::new("name").condition("count", Comparison::Less, Value::Int(1)),
                other_projection("count", "by_id", "by_name"),
                "a condition names the column \"count\", which is in the projection \
                 \"by_id\", and the query is on the projection \"by_name\"",
            ),
            (
                one("count", Value::Float(2.0)),
                wrong_type("count", ColumnType::Int, ColumnType::Float),
                "the column \"count\" is of the type int, \
                 and the value of its condition is of the type float",
            ),
            (
                one("weight", text("1.5")),
                wrong_type("weight", ColumnType::Float, ColumnType::Text),
                "the column \"weight\" is of the type float, \
                 and the value of its condition is of the type text",
            ),
            (
                one("tag", Value::Int(1)),
                wrong_type("tag", ColumnType::Text, ColumnType::Int),
                "the column \"tag\" is of the type text, \
                 and the value of its condition is of the type int",
            ),
            (
                // On the indexed column too.
                one("id", text("4")),
                wrong_type("id", ColumnType::Int, ColumnType::Text),
                "the column \"id\" is of the type int, \
                 and the value of its condition is of the type text",
            ),
            (
                one("count", Value::Missing),
                QueryError::MissingCondition {
                    column: "count".to_string(),
                },
                "the value of the condition on the column \"count\" is a missing value",
            ),
            (
                one("weight", Value::Float(f64::NAN)),
                QueryError::NotANumberCondition {
                    column: "weight".to_string(),
                },
                "the value of the condition on the column \"weight\" is \"not a number\"",
            ),
            (
                // A good condition before it does not help.
                one("count", Value::Int(2)).condition("tag", Comparison::Greater, Value::Missing),
                QueryError::MissingCondition {
                    column: "tag".to_string(),
                },
                "the value of the condition on the column \"tag\" is a missing value",
            ),
        ];
        let before = everything(&table, folder.path());
        let log = log_len(folder.path());
        let mut messages = Vec::new();
        for (query, expected, message) in refused {
            let by_select = table.select(&query).expect_err("a refused query");
            let by_delete = table.delete(&query).expect_err("a refused query");
            assert_eq!(
                by_select.to_string(),
                format!("the query is refused: {message}")
            );
            assert_eq!(by_delete.to_string(), by_select.to_string());
            assert!(message.contains(&format!(
                "{:?}",
                query.conditions.last().expect("one").column
            )));
            for error in [by_select, by_delete] {
                let Error::Query(error) = error else {
                    panic!("{error:?}");
                };
                assert_eq!(error, expected, "{query:?}");
            }
            messages.push(message);
        }
        // Each of the five kinds of refused condition has a message of
        // its own.
        let kinds = [
            "has no such column",
            "which is in the projection",
            "and the value of its condition is of the type",
            "is a missing value",
            "is \"not a number\"",
        ];
        for kind in kinds {
            assert!(messages.iter().any(|message| message.contains(kind)));
        }
        messages.sort();
        messages.dedup();
        assert_eq!(messages.len(), 11);
        // No file was read, and nothing was deleted.
        assert_eq!(everything(&table, folder.path()), before);
        assert_eq!(log_len(folder.path()), log);
        assert_eq!(table.counts().files_read_by_select, 0);
        assert_eq!(table.counts().column_bytes_read_by_select, 0);
        assert_eq!(table.counts().deleted_rows, 0);
    }

    #[test]
    fn delete_with_a_condition_deletes_the_rows_that_pass_it() {
        for bucket_rows in [3, 1000] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let table = condition_table(folder.path(), bucket_rows);
            let before = column_file_bytes(folder.path());
            let mut expected: Vec<u64> = (1..=14).collect();

            // A range and a condition: the ids 4 to 8 with a count of 2.
            // The named column plays no part.
            let query = Query::new("id")
                .low(End::Included(Value::Int(4)))
                .high(End::Included(Value::Int(8)))
                .columns(["tag"])
                .condition("count", Comparison::Equal, Value::Int(2));
            assert_eq!(selected(&table, &query), [4, 1, 12, 10]);
            let read = table.counts();
            assert_eq!(table.delete(&query).expect("delete"), 4);
            // What a delete reads is not counted as read by `select`.
            let counts = table.counts();
            assert_eq!(counts.files_read_by_select, read.files_read_by_select);
            assert_eq!(
                counts.column_bytes_read_by_select,
                read.column_bytes_read_by_select
            );
            assert_eq!(counts.deleted_rows, 4);
            // The rows are gone from every projection, and no other row.
            expected.retain(|number| ![4, 1, 12, 10].contains(number));
            assert_eq!(live(&table), expected);
            assert_eq!(table.delete(&query).expect("delete"), 0);

            // Conditions and no range, on the indexed `float` column.
            let query =
                Query::new("price").condition("price", Comparison::Greater, Value::Float(4.5));
            assert_eq!(table.delete(&query).expect("delete"), 2);
            expected.retain(|number| ![7, 14].contains(number));
            assert_eq!(live(&table), expected);

            // Two conditions: of the rows with a count of 5, the one with
            // the tag "a". The row with a missing tag stays.
            let query = Query::new("id")
                .condition("count", Comparison::Equal, Value::Int(5))
                .condition("tag", Comparison::LessOrEqual, text("a"));
            assert_eq!(table.delete(&query).expect("delete"), 2);
            expected.retain(|number| ![2, 6].contains(number));
            assert_eq!(live(&table), expected);

            // A condition that no row passes deletes nothing.
            let query = Query::new("id").condition("count", Comparison::Less, Value::Int(-100));
            assert_eq!(table.delete(&query).expect("delete"), 0);
            assert_eq!(live(&table), [3, 5, 8, 9, 11, 13]);
            assert_eq!(table.counts().deleted_rows, 8);
            assert_eq!(column_file_bytes(folder.path()), before);
        }
    }

    #[test]
    fn a_file_in_which_no_row_passes_a_condition_is_read_less_than_one_with_such_a_row() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = three_files(folder.path());
        // The columns of the one projection are `note`, `id`, which is
        // indexed, `price` and `long`. The second file has the ids 5 to 8.
        let second = folder.path().join("columns-000002");
        let read_by = |query: &Query| {
            let before = table.counts();
            let rows = table.select(query).expect("select");
            let after = table.counts();
            assert_eq!(after.files_read_by_select - before.files_read_by_select, 1);
            let bytes = after.column_bytes_read_by_select - before.column_bytes_read_by_select;
            (rows, bytes)
        };
        let in_range = Query::new("id")
            .low(End::Included(Value::Int(6)))
            .high(End::Included(Value::Int(7)))
            .columns(["long"]);
        let long = || text(&"long ".repeat(40));

        // No row of the range passes the condition: the indexed column
        // and the column of the condition are read, and not the row
        // numbers and not the named column.
        let none = in_range
            .clone()
            .condition("price", Comparison::Greater, Value::Float(100.0));
        let (rows, bytes_of_none) = read_by(&none);
        assert_eq!(rows, []);
        assert_eq!(bytes_of_none, bytes_of_parts(&second, false, &[1, 2]));

        // One row passes it: the row numbers and the named column are
        // read too. The column `note`, which neither the condition nor
        // the answer names, is not read.
        let one =
            in_range
                .clone()
                .condition("price", Comparison::GreaterOrEqual, Value::Float(7.0));
        let (rows, bytes_of_one) = read_by(&one);
        assert_eq!(rows, [row(7, [long()])]);
        assert_eq!(bytes_of_one, bytes_of_parts(&second, true, &[1, 2, 3]));
        assert!(bytes_of_none < bytes_of_one);

        // The same range with no condition reads the indexed column, the
        // row numbers and the named column: more than with a condition
        // that no row passes.
        let (rows, bytes_of_range) = read_by(&in_range);
        assert_eq!(rows, [row(6, [long()]), row(7, [long()])]);
        assert_eq!(bytes_of_range, bytes_of_parts(&second, true, &[1, 3]));
        assert!(bytes_of_none < bytes_of_range);

        // The columns of two conditions are both read, each once, also
        // when one is named twice and when one is the indexed column.
        let two = none
            .condition("note", Comparison::Equal, text("note 6"))
            .condition("price", Comparison::Less, Value::Float(200.0))
            .condition("id", Comparison::Greater, Value::Int(0));
        let (rows, bytes_of_two) = read_by(&two);
        assert_eq!(rows, []);
        assert_eq!(bytes_of_two, bytes_of_parts(&second, false, &[0, 1, 2]));

        // A column that a condition and the answer name is read once.
        let named = one.columns(["price", "long", "price"]);
        let (rows, bytes_of_named) = read_by(&named);
        assert_eq!(
            rows,
            [row(7, [Value::Float(7.0), long(), Value::Float(7.0)])]
        );
        assert_eq!(bytes_of_named, bytes_of_one);
    }

    #[test]
    fn of_a_file_with_no_row_in_the_range_no_column_of_a_condition_is_read() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 3, 1);
        // The file of `by_id` has the ids 10, 20 and 40.
        for id in [10, 40, 20] {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
        }
        let query = Query::new("id")
            .low(End::Included(Value::Int(25)))
            .high(End::Included(Value::Int(35)))
            .condition("note", Comparison::Equal, text("note 20"));
        assert_eq!(table.select(&query).expect("select"), []);
        let counts = table.counts();
        assert_eq!(counts.files_read_by_select, 1);
        assert_eq!(
            counts.column_bytes_read_by_select,
            bytes_of_parts(&folder.path().join("columns-000001"), false, &[0])
        );
    }

    /// The length of the log file of a table folder.
    fn log_len(folder: &Path) -> u64 {
        fs::metadata(folder.join("log")).expect("the log").len()
    }

    /// A table `typed` with buckets of `bucket_rows` rows and these
    /// settings of the log, made when `create` is set and opened
    /// otherwise.
    fn typed_with_log(
        folder: &Path,
        create: bool,
        bucket_rows: usize,
        max_log_bytes: u64,
        sync_writes: bool,
    ) -> Table {
        let options = Options {
            bucket_rows,
            max_open_buckets: 4,
            max_log_bytes,
            sync_writes,
        };
        if create {
            Table::create_with(folder, typed(), options).expect("create")
        } else {
            Table::open_with(folder, options).expect("open")
        }
    }

    #[test]
    fn a_new_table_has_an_empty_log_of_u64_keys() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        let bytes = fs::read(folder.path().join("log")).expect("read the log");
        // The marker, the version 2 and the key type 1, which is u64.
        assert_eq!(bytes, b"PLILOGFL\x02\0\0\0\x01");
        assert_eq!(bytes.len() as u64, EMPTY_LOG_LEN);
        assert_eq!(table.counts().rows_from_log, 0);
    }

    #[test]
    fn insert_adds_the_row_to_the_log_as_one_record_before_it_returns() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 1000, 4);
        let rows = [
            typed_row(5, "e", 0.5),
            vec![
                Value::Int(-3),
                text(""),
                Value::Float(-0.0),
                Value::Missing,
                Value::Missing,
            ],
            typed_row(5, "e", 0.5),
        ];
        for (at, values) in rows.iter().enumerate() {
            let number = table.insert(values).expect("insert");
            assert_eq!(number, at as u64 + 1);
            // The record is in the file when the insert has returned: a
            // put with the row number as its key, the sequence number 0
            // and the values of all columns of the row.
            let records = logged(folder.path());
            assert_eq!(records.len(), at + 1);
            assert_eq!(
                records[at],
                LogRecord::Put {
                    key: number,
                    sequence: 0,
                    value: crate::row_bytes::row_to_bytes(values),
                }
            );
            assert_eq!(
                row_of_record(&typed(), &records[at]),
                Ok(Some(values.clone()))
            );
        }
        assert_eq!(table.log().writes, 3);
        // A refused row is not in the log.
        table
            .insert(&[Value::Int(1)])
            .expect_err("a row with one value");
        assert_eq!(logged(folder.path()).len(), 3);
        assert_eq!(table.log().writes, 3);
    }

    #[test]
    fn insert_rows_adds_the_records_of_all_its_rows_in_one_write() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 4, 4);
        // A list that fills no bucket.
        let few: Vec<Vec<Value>> = (1..=3).map(|id| typed_row(id, "a", 1.0)).collect();
        assert_eq!(table.insert_rows(&few).expect("insert"), [1, 2, 3]);
        assert_eq!(table.log().writes, 1);
        assert_eq!(logged(folder.path()).len(), 3);
        assert_eq!(table.counts().column_files, 0);
        // A list that fills buckets, which are written as column files.
        let many: Vec<Vec<Value>> = (4..=20).map(|id| typed_row(id, "b", 2.0)).collect();
        let numbers = table.insert_rows(&many).expect("insert");
        assert_eq!(numbers, (4..=20).collect::<Vec<u64>>());
        assert_eq!(table.log().writes, 2);
        assert!(table.counts().column_files >= 12);

        let expected: Vec<LogRecord<u64>> = (1..)
            .zip(few.iter().chain(&many))
            .map(|(number, values)| row_record(number, values))
            .collect();
        assert_eq!(logged(folder.path()), expected);
        // A refused list and an empty one write nothing.
        table
            .insert_rows(&[typed_row(21, "c", 3.0), vec![Value::Int(1)]])
            .expect_err("a row with one value");
        assert_eq!(table.insert_rows(&[]).expect("insert"), []);
        assert_eq!(logged(folder.path()), expected);

        // And the rows come back from the log, each in every projection.
        let rows = typed_rows(&table);
        drop(table);
        let table = typed_reopened(folder.path(), 4, 4);
        assert_eq!(typed_rows(&table), rows);
        assert_eq!(table.counts().rows_from_log, 20);
    }

    #[test]
    fn insert_rows_adds_nothing_to_the_log_when_a_column_file_cannot_be_written() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        table.insert(&typed_row(1, "a", 1.0)).expect("insert");
        let blocker = folder.path().join("columns-000005");
        fs::create_dir(&blocker).expect("make a folder");
        let rows: Vec<Vec<Value>> = (2..=9).map(|id| typed_row(id, "b", id as f64)).collect();
        let error = table.insert_rows(&rows).expect_err("a failed write");
        assert!(matches!(error, Error::Io(_)), "{error:?}");
        // No row of the list is in the table, and none is in the log: a
        // table that is dropped now does not get them back.
        assert_eq!(
            logged(folder.path()),
            [row_record(1, &typed_row(1, "a", 1.0))]
        );
        drop(table);
        fs::remove_dir(&blocker).expect("remove the folder");
        let table = typed_reopened(folder.path(), 2, 4);
        assert_eq!(table.counts().rows_from_log, 1);
        for rows in typed_rows(&table) {
            assert_eq!(rows.len(), 1);
        }
        assert_eq!(table.insert_rows(&rows).expect("insert").len(), 8);
    }

    #[test]
    fn a_table_dropped_with_rows_only_in_its_log_opens_with_every_row() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 1000, 4);
        for id in 1..=30 {
            let name = format!("name {}", id % 7);
            table
                .insert(&typed_row(id % 11, &name, id as f64 / 4.0))
                .expect("insert");
        }
        table
            .insert_rows(&[typed_row(40, "x", 0.25), typed_row(41, "y", 0.5)])
            .expect("insert");
        let rows = typed_rows(&table);
        assert_eq!(table.counts(), no_select(0));
        drop(table);
        assert_eq!(names(folder.path()), ["lock", "log", "table-description"]);

        let table = typed_reopened(folder.path(), 1000, 4);
        assert_eq!(typed_rows(&table), rows);
        assert_eq!(
            table.counts(),
            Counts {
                rows_from_log: 32,
                ..no_select(0)
            }
        );
        // The open wrote nothing: the rows are in the log still, and the
        // next row follows them.
        assert_eq!(logged(folder.path()).len(), 32);
        assert_eq!(table.insert(&typed_row(50, "z", 9.0)).expect("insert"), 33);
        drop(table);
        let table = typed_reopened(folder.path(), 1000, 4);
        assert_eq!(table.counts().rows_from_log, 33);
        assert_eq!(table.rows_of("by_price").expect("rows").len(), 33);
    }

    #[test]
    fn close_makes_a_save_point_and_starts_the_log_again_empty() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        for id in 1..=5 {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
        }
        assert_eq!(logged(folder.path()).len(), 5);
        let rows = typed_rows(&table);
        table.close().expect("close");
        assert_eq!(log_len(folder.path()), EMPTY_LOG_LEN);
        assert_eq!(logged(folder.path()), []);
        assert_eq!(list_in(folder.path()).next_row, 6);

        let table = typed_reopened(folder.path(), 2, 4);
        assert_eq!(table.counts().rows_from_log, 0);
        assert_eq!(typed_rows(&table), rows);
    }

    #[test]
    fn an_insert_that_takes_the_log_past_its_limit_makes_a_save_point() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_with_log(folder.path(), true, 1000, 300, false);
        // One record of these rows has 77 bytes: the length and the
        // checksum, the kind, the key, the sequence number and the row.
        // Three fit below the limit.
        let record_len =
            8 + 1 + 8 + 8 + crate::row_bytes::row_to_bytes(&typed_row(1, "a", 1.0)).len() as u64;
        assert_eq!(record_len, 77);
        for id in 1..=3 {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
            assert_eq!(
                log_len(folder.path()),
                EMPTY_LOG_LEN + id as u64 * record_len
            );
        }
        assert!(!folder.path().join("table-list").exists());
        assert_eq!(table.counts(), no_select(0));
        // The fourth write takes the log to 321 bytes, past the 300.
        table.insert(&typed_row(4, "a", 1.0)).expect("insert");
        assert_eq!(log_len(folder.path()), EMPTY_LOG_LEN);
        // The save point wrote the open bucket of every projection as a
        // column file, with its four rows, and the table's list.
        assert_eq!(table.counts(), no_select(3));
        let mut expected: Vec<String> = (1..=3).map(column_file_name).collect();
        expected.extend(
            [
                "deleted-rows",
                "lock",
                "log",
                "table-description",
                "table-list",
            ]
            .map(String::from),
        );
        assert_eq!(names(folder.path()), expected);
        let list = list_in(folder.path());
        assert_eq!((list.next_row, list.next_file), (5, 4));
        for projection in &list.projections {
            assert_eq!(projection.file_numbers().len(), 1);
        }

        // The table goes on, and the log holds the rows after the save
        // point only.
        for id in 5..=6 {
            assert_eq!(
                table.insert(&typed_row(id, "b", 2.0)).expect("insert"),
                id as u64
            );
        }
        assert_eq!(
            logged(folder.path()),
            [
                row_record(5, &typed_row(5, "b", 2.0)),
                row_record(6, &typed_row(6, "b", 2.0)),
            ]
        );
        let rows = typed_rows(&table);
        assert_eq!(rows[0].len(), 6);
        drop(table);

        // Four rows come from the column files of the list, and two from
        // the log.
        let table = typed_with_log(folder.path(), false, 1000, 300, false);
        assert_eq!(
            table.counts(),
            Counts {
                rows_from_log: 2,
                ..no_select(3)
            }
        );
        assert_eq!(typed_rows(&table), rows);
        assert_eq!(table.insert(&typed_row(7, "c", 3.0)).expect("insert"), 7);
    }

    #[test]
    fn insert_rows_makes_one_save_point_after_its_write_when_the_log_is_past_its_limit() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_with_log(folder.path(), true, 4, 300, false);
        let rows: Vec<Vec<Value>> = (1..=30).map(|id| typed_row(id, "a", id as f64)).collect();
        assert_eq!(table.insert_rows(&rows).expect("insert").len(), 30);
        // All thirty records went into the log with one write, far past
        // the limit, and then the save point emptied it.
        assert_eq!(table.log().writes, 1);
        assert_eq!(log_len(folder.path()), EMPTY_LOG_LEN);
        let list = list_in(folder.path());
        assert_eq!(list.next_row, 31);
        let in_the_list: usize = list
            .projections
            .iter()
            .map(|projection| projection.file_numbers().len())
            .sum();
        assert_eq!(table.counts().column_files as usize, in_the_list);
        let all = typed_rows(&table);
        drop(table);

        let table = typed_with_log(folder.path(), false, 4, 300, false);
        assert_eq!(table.counts().rows_from_log, 0);
        assert_eq!(typed_rows(&table), all);
        // A small list stays below the limit and makes no save point.
        table
            .insert_rows(&[typed_row(31, "b", 0.5), typed_row(32, "b", 0.5)])
            .expect("insert");
        assert_eq!(logged(folder.path()).len(), 2);
        assert_eq!(list_in(folder.path()).next_row, 31);
    }

    #[test]
    fn many_save_points_by_the_size_of_the_log_keep_the_log_small_and_every_row() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_with_log(folder.path(), true, 8, 1000, false);
        let mut largest = 0;
        for id in 1..=500 {
            let name = format!("name {}", id % 13);
            table
                .insert(&typed_row(id % 50, &name, (id % 17) as f64))
                .expect("insert");
            largest = largest.max(log_len(folder.path()));
        }
        // No insert left the log past the limit.
        assert!(largest <= 1000, "{largest}");
        assert!(list_in(folder.path()).next_row > 400);
        let rows = typed_rows(&table);
        assert_eq!(rows[2].len(), 500);
        drop(table);

        let table = typed_with_log(folder.path(), false, 8, 1000, false);
        assert_eq!(typed_rows(&table), rows);
        let from_log = table.counts().rows_from_log;
        assert_eq!(from_log, 501 - list_in(folder.path()).next_row);
        assert_eq!(table.insert(&typed_row(1, "a", 1.0)).expect("insert"), 501);
    }

    #[test]
    fn a_zero_in_max_log_bytes_is_refused_and_nothing_is_changed() {
        let zero = Options {
            max_log_bytes: 0,
            ..Options::default()
        };
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("table");
        let error = Table::create_with(&path, typed(), zero).expect_err("no log");
        assert!(matches!(error, Error::ZeroMaxLogBytes), "{error:?}");
        assert!(!path.exists());

        Table::create(&path, typed())
            .expect("create")
            .close()
            .expect("close");
        let before = files(&path);
        let error = Table::open_with(&path, zero).expect_err("no log");
        assert!(matches!(error, Error::ZeroMaxLogBytes), "{error:?}");
        assert_eq!(files(&path), before);
        // One byte is a limit: every insert makes a save point.
        let one = Options {
            max_log_bytes: 1,
            ..Options::default()
        };
        let table = Table::open_with(&path, one).expect("open");
        table.insert(&typed_row(1, "a", 1.0)).expect("insert");
        assert_eq!(log_len(&path), EMPTY_LOG_LEN);
        assert_eq!(table.counts().column_files, 3);
    }

    #[test]
    fn a_log_cut_inside_its_last_record_loses_that_row_whole_and_no_other() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        for id in 1..=4 {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
        }
        let four = typed_rows(&table);
        let with_four = log_len(folder.path());
        table.insert(&typed_row(5, "b", 2.0)).expect("insert");
        let with_five = log_len(folder.path());
        drop(table);

        // Every cut inside the record of the fifth row: in its length, in
        // its checksum and in its content.
        for cut_at in [with_four + 1, with_four + 6, with_five - 20, with_five - 1] {
            let copy = tempfile::tempdir().expect("a temporary folder");
            for (name, bytes) in files(folder.path()) {
                fs::write(copy.path().join(name), bytes).expect("write");
            }
            let log = OpenOptions::new()
                .write(true)
                .open(copy.path().join("log"))
                .expect("open the log");
            log.set_len(cut_at).expect("cut the log");
            drop(log);

            let table = typed_reopened(copy.path(), 2, 4);
            // The first four rows are in every projection, and the fifth
            // is in none.
            assert_eq!(typed_rows(&table), four, "cut at {cut_at}");
            assert_eq!(table.counts().rows_from_log, 4);
            // The half of a record is cut off, and the next row takes the
            // number of the lost one and follows the fourth in the log.
            assert_eq!(log_len(copy.path()), with_four);
            assert_eq!(table.insert(&typed_row(6, "c", 3.0)).expect("insert"), 5);
            let records = logged(copy.path());
            assert_eq!(records.len(), 5);
            assert_eq!(records[4], row_record(5, &typed_row(6, "c", 3.0)));
            drop(table);
            let table = typed_reopened(copy.path(), 2, 4);
            assert_eq!(table.rows_of("by_name").expect("rows").len(), 5);
        }
    }

    #[test]
    fn a_log_with_a_damaged_record_in_the_middle_ends_there() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 1000, 4);
        table.insert(&typed_row(1, "a", 1.0)).expect("insert");
        let with_one = log_len(folder.path());
        table.insert(&typed_row(2, "b", 2.0)).expect("insert");
        table.insert(&typed_row(3, "c", 3.0)).expect("insert");
        drop(table);
        let mut bytes = fs::read(folder.path().join("log")).expect("read");
        bytes[with_one as usize + 12] ^= 0xff;
        fs::write(folder.path().join("log"), bytes).expect("write");

        let table = typed_reopened(folder.path(), 1000, 4);
        assert_eq!(table.counts().rows_from_log, 1);
        for rows in typed_rows(&table) {
            assert_eq!(rows.len(), 1);
        }
        assert_eq!(log_len(folder.path()), with_one);
    }

    /// A folder of a table `typed` that was dropped with three rows in
    /// its log, two of them in column files that are in no list, and a
    /// leftover temporary file.
    fn dropped_with_a_log(folder: &Path) {
        let table = typed_table(folder, 2, 4);
        for id in 1..=3 {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
        }
        assert_eq!(table.counts().column_files, 3);
        drop(table);
        fs::write(folder.join("table-list.tmp"), b"half").expect("write");
    }

    #[test]
    fn a_log_of_another_key_type_is_refused_and_nothing_is_changed() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        dropped_with_a_log(folder.path());
        fs::remove_file(folder.path().join("log")).expect("remove the log");
        let mut log = LogWriter::<String>::open(folder.path().join("log")).expect("a log");
        log.append(&[LogRecord::Put {
            key: "1".to_string(),
            sequence: 0,
            value: crate::row_bytes::row_to_bytes(&typed_row(1, "a", 1.0)),
        }])
        .expect("append");
        drop(log);
        let before = files(folder.path());

        for _ in 0..2 {
            let error = Table::open(folder.path()).expect_err("a log of text keys");
            assert!(
                matches!(
                    error,
                    Error::Log(LogError::WrongKeyType {
                        file: pli_engine::KeyType::Text,
                        expected: pli_engine::KeyType::U64,
                    })
                ),
                "{error:?}"
            );
            assert_eq!(files(folder.path()), before);
        }
    }

    #[test]
    fn a_log_with_a_wrong_marker_or_an_unknown_version_is_refused_and_nothing_is_changed() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        dropped_with_a_log(folder.path());
        let sound = fs::read(folder.path().join("log")).expect("read");

        let mut wrong_marker = sound.clone();
        wrong_marker[0] = b'X';
        let mut unknown_version = sound.clone();
        unknown_version[8] = 3;
        let mut unknown_key_type = sound.clone();
        unknown_key_type[12] = 9;
        /// Which of the three errors an error is.
        fn kind(error: &Error) -> &'static str {
            match error {
                Error::Log(LogError::BadMarker) => "marker",
                Error::Log(LogError::UnknownVersion(3)) => "version",
                Error::Log(LogError::UnknownKeyType(9)) => "key type",
                _ => "another error",
            }
        }
        let cases = [
            (wrong_marker, "marker"),
            (unknown_version, "version"),
            (unknown_key_type, "key type"),
        ];
        for (bytes, expected) in cases {
            fs::write(folder.path().join("log"), bytes).expect("write");
            let before = files(folder.path());
            let error = Table::open(folder.path()).expect_err("a log that cannot be used");
            assert_eq!(kind(&error), expected, "{error:?}");
            // The leftovers are there still, and the log is as it was.
            assert_eq!(files(folder.path()), before);
            assert!(folder.path().join("table-list.tmp").exists());
        }

        // With its own log the table opens, with its three rows.
        fs::write(folder.path().join("log"), sound).expect("write");
        let table = typed_reopened(folder.path(), 2, 4);
        assert_eq!(table.counts().rows_from_log, 3);
        assert!(!folder.path().join("table-list.tmp").exists());
    }

    #[test]
    fn a_record_that_is_not_a_row_is_refused_with_its_row_number_and_nothing_is_changed() {
        let put = |value: Vec<u8>| LogRecord::Put {
            key: 4,
            sequence: 0,
            value,
        };
        let sound = crate::row_bytes::row_to_bytes(&typed_row(4, "d", 4.0));
        let mut too_long = sound.clone();
        too_long.push(0);
        let mut other_type = sound.clone();
        other_type[0] = 3;
        // A row of a table with other columns.
        let other_table = crate::row_bytes::row_to_bytes(&[text("a"), Value::Int(1)]);
        // Rows the table does not take: no value in an indexed column,
        // and a float that is "not a number".
        let mut missing_indexed = typed_row(4, "d", 4.0);
        missing_indexed[1] = Value::Missing;
        let mut not_a_number = typed_row(4, "d", 4.0);
        not_a_number[2] = Value::Float(f64::NAN);
        let cases = [
            (
                put(sound[..sound.len() - 1].to_vec()),
                LogRecordError::Truncated,
            ),
            (put(Vec::new()), LogRecordError::Truncated),
            (put(too_long), LogRecordError::TooLong),
            (
                put(other_type),
                LogRecordError::WrongType {
                    column: "id".to_string(),
                    tag: 3,
                },
            ),
            (
                put(other_table),
                LogRecordError::WrongType {
                    column: "id".to_string(),
                    tag: 3,
                },
            ),
            (
                put(crate::row_bytes::row_to_bytes(&missing_indexed)),
                LogRecordError::Row(RowError::MissingIndexed {
                    column: "name".to_string(),
                }),
            ),
            (
                put(crate::row_bytes::row_to_bytes(&not_a_number)),
                LogRecordError::Row(RowError::NotANumber {
                    column: "price".to_string(),
                }),
            ),
        ];
        for (record, expected) in cases {
            let folder = tempfile::tempdir().expect("a temporary folder");
            dropped_with_a_log(folder.path());
            let mut log = LogWriter::<u64>::open(folder.path().join("log")).expect("the log");
            // A sound row follows the record that is none.
            log.append(&[record, row_record(5, &typed_row(5, "e", 5.0))])
                .expect("append");
            drop(log);
            let before = files(folder.path());

            let error = Table::open(folder.path()).expect_err("a record that is no row");
            match &error {
                Error::LogRecord { row, error } => {
                    assert_eq!(*row, 4);
                    assert_eq!(error, &expected);
                }
                other => panic!("{other:?}"),
            }
            assert!(error.to_string().contains("row 4"), "{error}");
            assert_eq!(files(folder.path()), before);
        }
    }

    #[test]
    fn a_folder_with_no_log_opens_and_gets_one() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        for id in 1..=3 {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
        }
        let rows = typed_rows(&table);
        table.close().expect("close");
        fs::remove_file(folder.path().join("log")).expect("remove the log");

        let table = typed_reopened(folder.path(), 2, 4);
        assert_eq!(typed_rows(&table), rows);
        assert_eq!(table.counts().rows_from_log, 0);
        assert_eq!(log_len(folder.path()), EMPTY_LOG_LEN);
        assert_eq!(table.insert(&typed_row(4, "b", 2.0)).expect("insert"), 4);
        assert_eq!(logged(folder.path()).len(), 1);
    }

    #[test]
    fn the_rows_of_a_log_that_was_not_emptied_after_a_save_point_are_not_put_back_twice() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        for id in 1..=5 {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
        }
        let rows = typed_rows(&table);
        let log = fs::read(folder.path().join("log")).expect("read");
        table.close().expect("close");
        // As after a crash between the writing of the list and the
        // emptying of the log: the list has the five rows, and so has the
        // log.
        fs::write(folder.path().join("log"), &log).expect("write");

        let table = typed_reopened(folder.path(), 2, 4);
        assert_eq!(table.counts().rows_from_log, 0);
        assert_eq!(typed_rows(&table), rows);
        assert_eq!(table.insert(&typed_row(6, "b", 2.0)).expect("insert"), 6);
        let with_six = typed_rows(&table);
        drop(table);
        // The sixth row is behind the five in the log, and is put back.
        let table = typed_reopened(folder.path(), 2, 4);
        assert_eq!(table.counts().rows_from_log, 1);
        assert_eq!(typed_rows(&table), with_six);
    }

    #[test]
    fn without_sync_writes_no_insert_forces_the_log_to_disk() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        for id in 1..=5 {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
        }
        table
            .insert_rows(&[typed_row(6, "a", 1.0), typed_row(7, "a", 1.0)])
            .expect("insert");
        assert_eq!(table.log().writes, 6);
        assert_eq!(table.log().forcings, 0);
    }

    #[test]
    fn with_sync_writes_every_insert_forces_the_log_to_disk_once_before_it_returns() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_with_log(folder.path(), true, 2, 1 << 20, true);
        for id in 1..=5 {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
            assert_eq!(table.log().forcings, id as u64);
        }
        // A list is one write and one forcing, with files or without.
        table
            .insert_rows(&[typed_row(6, "a", 1.0), typed_row(7, "a", 1.0)])
            .expect("insert");
        assert_eq!(table.log().forcings, 6);
        table
            .insert_rows(&[typed_row(8, "a", 1.0)])
            .expect("insert");
        assert_eq!(table.log().forcings, 7);
        // A refused row forces nothing.
        table.insert(&[Value::Int(1)]).expect_err("one value");
        assert_eq!(table.log().forcings, 7);
        assert_eq!(table.log().writes, 7);
        let rows = typed_rows(&table);
        drop(table);

        // The same rows as without the option, after a drop too.
        let table = typed_with_log(folder.path(), false, 2, 1 << 20, true);
        assert_eq!(typed_rows(&table), rows);
        assert_eq!(table.counts().rows_from_log, 8);
        assert_eq!(table.insert(&typed_row(9, "b", 2.0)).expect("insert"), 9);
        assert_eq!(table.log().forcings, 1);
    }

    #[test]
    fn after_a_forcing_that_failed_the_table_takes_no_rows_until_it_is_opened_again() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_with_log(folder.path(), true, 1000, 1 << 20, true);
        table.insert(&typed_row(1, "a", 1.0)).expect("insert");
        table.log().fail_next_sync = true;
        let error = table
            .insert(&typed_row(2, "b", 2.0))
            .expect_err("a forcing that failed");
        assert!(matches!(error, Error::Io(_)), "{error:?}");
        // The record is in the log, and so the row is in the table.
        assert_eq!(logged(folder.path()).len(), 2);
        let with_two = everything(&table, folder.path());
        assert_eq!(with_two.0[0].len(), 2);
        let log = fs::read(folder.path().join("log")).expect("read");

        // The forcing itself would work again, and still no row is
        // taken: the log on disk may have a hole where the second record
        // is.
        for _ in 0..2 {
            let error = table.insert(&typed_row(3, "c", 3.0)).expect_err("no rows");
            assert!(matches!(error, Error::LogNotForced), "{error:?}");
            let error = table
                .insert_rows(&[typed_row(3, "c", 3.0), typed_row(4, "d", 4.0)])
                .expect_err("no rows");
            assert!(matches!(error, Error::LogNotForced), "{error:?}");
            assert_eq!(everything(&table, folder.path()), with_two);
            assert_eq!(fs::read(folder.path().join("log")).expect("read"), log);
        }
        assert_eq!(table.log().forcings, 1);
        // Reading goes on.
        assert_eq!(table.select(&Query::new("id")).expect("select").len(), 2);
        drop(table);

        // Opened again, the table has both rows and takes rows.
        let table = typed_with_log(folder.path(), false, 1000, 1 << 20, true);
        assert_eq!(table.counts().rows_from_log, 2);
        assert_eq!(table.insert(&typed_row(3, "c", 3.0)).expect("insert"), 3);
    }

    #[test]
    fn a_forcing_that_failed_for_a_list_leaves_the_list_in_the_table_and_stops_the_writes() {
        for bucket_rows in [2, 1000] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let table = typed_with_log(folder.path(), true, bucket_rows, 1 << 20, true);
            table.log().fail_next_sync = true;
            let rows: Vec<Vec<Value>> = (1..=5).map(|id| typed_row(id, "a", 1.0)).collect();
            let error = table.insert_rows(&rows).expect_err("a forcing that failed");
            assert!(matches!(error, Error::Io(_)), "{error:?}");
            assert_eq!(logged(folder.path()).len(), 5);
            assert_eq!(table.rows_of("by_id").expect("rows").len(), 5);
            let error = table.insert(&typed_row(6, "b", 2.0)).expect_err("no rows");
            assert!(matches!(error, Error::LogNotForced), "{error:?}");
            // A close still makes its save point, with every row.
            table.close().expect("close");
            let table = typed_with_log(folder.path(), false, bucket_rows, 1 << 20, true);
            assert_eq!(table.counts().rows_from_log, 0);
            assert_eq!(table.rows_of("by_name").expect("rows").len(), 5);
            assert_eq!(table.insert(&typed_row(6, "b", 2.0)).expect("insert"), 6);
        }
    }
    #[test]
    fn open_with_sync_writes_makes_a_save_point_when_the_log_held_records() {
        for bucket_rows in [2, 1000] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            // The table before did not force its log to disk.
            let table = typed_with_log(folder.path(), true, bucket_rows, 1 << 20, false);
            for id in 1..=5 {
                table.insert(&typed_row(id, "a", 1.0)).expect("insert");
            }
            let rows = typed_rows(&table);
            drop(table);
            assert_eq!(logged(folder.path()).len(), 5);
            assert!(!folder.path().join(table_list::FILE_NAME).exists());

            let table = typed_with_log(folder.path(), false, bucket_rows, 1 << 20, true);
            // The rows were put back, and then went into column files
            // that the list names. The log is empty, and was not forced.
            assert_eq!(table.counts().rows_from_log, 5);
            assert_eq!(typed_rows(&table), rows);
            assert_eq!(log_len(folder.path()), EMPTY_LOG_LEN);
            assert_eq!(list_in(folder.path()).next_row, 6);
            assert_eq!(table.log().forcings, 0);
            let files = column_files(folder.path());
            assert_eq!(table.counts().column_files, files.len() as u64);
            assert!(!files.is_empty());
            // The next row is the only record of the log.
            assert_eq!(table.insert(&typed_row(6, "b", 2.0)).expect("insert"), 6);
            assert_eq!(table.log().forcings, 1);
            assert_eq!(logged(folder.path()).len(), 1);
            let with_six = typed_rows(&table);
            drop(table);

            // Nothing depends on the old records: with the log emptied
            // by hand, the five rows are still there.
            let log = fs::read(folder.path().join("log")).expect("read");
            fs::write(folder.path().join("log"), &log[..EMPTY_LOG_LEN as usize]).expect("write");
            let table = typed_with_log(folder.path(), false, bucket_rows, 1 << 20, true);
            assert_eq!(table.counts().rows_from_log, 0);
            assert_eq!(typed_rows(&table), rows);
            drop(table);
            fs::write(folder.path().join("log"), log).expect("write");
            let table = typed_with_log(folder.path(), false, bucket_rows, 1 << 20, true);
            assert_eq!(table.counts().rows_from_log, 1);
            assert_eq!(typed_rows(&table), with_six);
        }
    }

    #[test]
    fn open_with_sync_writes_makes_a_save_point_after_a_forcing_that_failed() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_with_log(folder.path(), true, 1000, 1 << 20, true);
        table.insert(&typed_row(1, "a", 1.0)).expect("insert");
        table.log().fail_next_sync = true;
        table
            .insert(&typed_row(2, "b", 2.0))
            .expect_err("a forcing that failed");
        drop(table);
        // The record that may not be on disk is not kept in the log: its
        // row is in a column file before the table takes the next row.
        let table = typed_with_log(folder.path(), false, 1000, 1 << 20, true);
        assert_eq!(table.counts().rows_from_log, 2);
        assert_eq!(log_len(folder.path()), EMPTY_LOG_LEN);
        assert_eq!(list_in(folder.path()).next_row, 3);
        assert_eq!(table.insert(&typed_row(3, "c", 3.0)).expect("insert"), 3);
        assert_eq!(logged(folder.path()).len(), 1);
    }

    #[test]
    fn open_makes_no_save_point_for_an_empty_log_or_without_sync_writes() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        drop(typed_with_log(folder.path(), true, 1000, 1 << 20, true));
        drop(typed_with_log(folder.path(), false, 1000, 1 << 20, true));
        assert!(!folder.path().join(table_list::FILE_NAME).exists());

        let table = typed_with_log(folder.path(), false, 1000, 1 << 20, false);
        table.insert(&typed_row(1, "a", 1.0)).expect("insert");
        drop(table);
        drop(typed_with_log(folder.path(), false, 1000, 1 << 20, false));
        assert!(!folder.path().join(table_list::FILE_NAME).exists());
        assert_eq!(logged(folder.path()).len(), 1);
        assert_eq!(column_files(folder.path()), [] as [&str; 0]);
    }

    /// The folders forced to disk on this thread since the last call.
    fn folders_forced() -> Vec<PathBuf> {
        FOLDERS_FORCED.with(|forced| std::mem::take(&mut *forced.borrow_mut()))
    }

    #[test]
    fn create_forces_the_folder_and_the_folders_above_the_ones_it_made() {
        for sync_writes in [false, true] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let path = folder.path().join("a").join("b");
            folders_forced();
            drop(typed_with_log(&path, true, 1000, 1 << 20, sync_writes));
            // The table's folder, then the folder above each folder that
            // was made: above `b`, and above `a`.
            assert_eq!(
                folders_forced(),
                [
                    path.as_path(),
                    folder.path().join("a").as_path(),
                    folder.path()
                ]
            );
        }
    }

    #[test]
    fn create_on_a_folder_that_is_there_forces_only_that_folder() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        folders_forced();
        drop(typed_with_log(folder.path(), true, 1000, 1 << 20, true));
        assert_eq!(folders_forced(), [folder.path()]);
        // A create that is refused forces nothing.
        Table::create(folder.path(), typed()).expect_err("a table is there");
        assert_eq!(folders_forced(), [] as [&Path; 0]);
    }

    #[test]
    fn open_forces_the_folder_of_the_log_only_with_sync_writes() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        drop(typed_with_log(folder.path(), true, 1000, 1 << 20, false));
        folders_forced();
        drop(typed_with_log(folder.path(), false, 1000, 1 << 20, false));
        assert_eq!(folders_forced(), [] as [&Path; 0]);
        drop(typed_with_log(folder.path(), false, 1000, 1 << 20, true));
        assert_eq!(folders_forced(), [folder.path()]);
    }

    #[test]
    fn the_folder_above_a_path_of_one_name_is_the_current_folder() {
        assert_eq!(folder_above(Path::new("table")), Path::new("."));
        assert_eq!(folder_above(Path::new("data/table")), Path::new("data"));
        assert_eq!(folder_above(Path::new("/table")), Path::new("/"));
        assert_eq!(folder_above(Path::new("/")), Path::new("."));
    }

    /// The row numbers of the rows a table `typed` has, in ascending
    /// order. Every projection has the same rows, through `rows_of` and
    /// through `select`.
    fn live(table: &Table) -> Vec<u64> {
        let mut of_each = typed_rows(table).into_iter().map(|rows| {
            let mut numbers = numbers_of(&rows);
            numbers.sort_unstable();
            numbers
        });
        let first = of_each.next().expect("a projection");
        for other in of_each {
            assert_eq!(other, first);
        }
        first
    }

    /// The bytes of every column file of a folder, by name.
    fn column_file_bytes(folder: &Path) -> Vec<(String, Vec<u8>)> {
        column_files(folder)
            .into_iter()
            .map(|name| {
                let bytes = fs::read(folder.join(&name)).expect("read");
                (name, bytes)
            })
            .collect()
    }

    /// The bytes of a file `deleted-rows` with these row numbers, in this
    /// order.
    fn deleted_rows_file(rows: &[u64]) -> Vec<u8> {
        let mut bytes = b"PLIDELET".to_vec();
        bytes.extend_from_slice(&1u32.to_le_bytes());
        bytes.extend_from_slice(&(rows.len() as u64).to_le_bytes());
        for row in rows {
            bytes.extend_from_slice(&row.to_le_bytes());
        }
        let checksum = pli_engine::crc32(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        bytes
    }

    fn deleted_in(folder: &Path) -> Vec<u64> {
        let rows = read_deleted_rows(folder).expect("read the deleted rows");
        rows.into_iter().collect()
    }

    fn delete(row: u64) -> LogRecord<u64> {
        LogRecord::Delete {
            key: row,
            sequence: 0,
        }
    }

    #[test]
    fn a_row_is_deleted_from_an_open_bucket_and_from_a_column_file() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        for id in 1..=5 {
            table
                .insert(&typed_row(id, "a", id as f64))
                .expect("insert");
        }
        // The rows 1 to 4 are in column files, and row 5 is in an open
        // bucket of every projection.
        assert_eq!(table.counts(), no_select(6));
        let in_files: Vec<u64> = column_files(folder.path())
            .iter()
            .flat_map(|name| rows_of_file(&folder.path().join(name)))
            .map(|row| row.number)
            .collect();
        assert!(in_files.contains(&2) && !in_files.contains(&5));
        let before = column_file_bytes(folder.path());
        let all = typed_rows(&table);

        assert_eq!(table.delete_rows(&[5]).expect("delete"), 1);
        assert_eq!(live(&table), [1, 2, 3, 4]);
        assert_eq!(table.delete_rows(&[2]).expect("delete"), 1);
        assert_eq!(live(&table), [1, 3, 4]);
        assert_eq!(table.counts().deleted_rows, 2);
        assert_eq!(table.counts().column_files, 6);
        // The other rows are as they were, in every projection.
        let without: Vec<Vec<Row>> = all
            .iter()
            .map(|rows| {
                let kept = rows.iter().filter(|row| ![2, 5].contains(&row.number));
                kept.cloned().collect()
            })
            .collect();
        assert_eq!(typed_rows(&table), without);
        // A range and named columns leave the deleted rows out too.
        let query = Query::new("id")
            .low(End::Included(Value::Int(2)))
            .columns(["note"]);
        assert_eq!(
            table.select(&query).expect("select"),
            [row(3, [text("note 3")]), row(4, [text("note 4")])]
        );
        // No column file was changed, and none was written.
        assert_eq!(column_file_bytes(folder.path()), before);
        // The rows are still in their files: a delete changes no file.
        table.close().expect("close");
        let mut in_files: Vec<u64> = column_files(folder.path())
            .iter()
            .flat_map(|name| rows_of_file(&folder.path().join(name)))
            .map(|row| row.number)
            .collect();
        in_files.sort_unstable();
        in_files.dedup();
        assert_eq!(in_files, [1, 2, 3, 4, 5]);
        assert_eq!(column_file_bytes(folder.path())[..6], before[..]);
    }

    #[test]
    fn a_number_no_row_has_one_given_twice_and_one_deleted_before_are_not_counted() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        // A table with no row has no row to delete.
        assert_eq!(table.delete_rows(&[1]).expect("delete"), 0);
        assert_eq!(table.delete_rows(&[]).expect("delete"), 0);
        for id in 1..=5 {
            table
                .insert(&typed_row(id, "a", id as f64))
                .expect("insert");
        }
        // No row has the number 0, 6 or the highest number there is.
        assert_eq!(table.delete_rows(&[0, 6, u64::MAX]).expect("delete"), 0);
        assert_eq!(table.counts().deleted_rows, 0);
        assert_eq!(live(&table), [1, 2, 3, 4, 5]);
        // Given twice, it is deleted once.
        assert_eq!(table.delete_rows(&[3, 3, 7, 3]).expect("delete"), 1);
        assert_eq!(live(&table), [1, 2, 4, 5]);
        // Deleted before, it is not counted again.
        assert_eq!(table.delete_rows(&[3]).expect("delete"), 0);
        assert_eq!(table.delete_rows(&[4, 3, 1, 0, 4]).expect("delete"), 2);
        assert_eq!(live(&table), [2, 5]);
        assert_eq!(table.counts().deleted_rows, 3);
        // One record for each deleted row, and none for the others.
        assert_eq!(
            logged(folder.path())[5..],
            [delete(3), delete(1), delete(4)]
        );
    }

    #[test]
    fn delete_with_a_range_of_several_rows_of_none_and_with_no_range() {
        for bucket_rows in [4, 1000] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let table = queried_table(folder.path(), bucket_rows);
            let before = column_file_bytes(folder.path());
            // What a delete reads is not counted as read by `select`.
            let delete = |query: &Query| {
                let read = table.counts();
                let deleted = table.delete(query).expect("delete");
                let after = table.counts();
                assert_eq!(after.files_read_by_select, read.files_read_by_select);
                assert_eq!(
                    after.column_bytes_read_by_select,
                    read.column_bytes_read_by_select
                );
                deleted
            };

            // A range that holds several rows: the ids 4 to 7, on the
            // float projection, with one end that is not included.
            let query = Query::new("price")
                .low(End::Included(Value::Float(2.0)))
                .high(End::NotIncluded(Value::Float(4.0)));
            let selected = numbers_of(&table.select(&query).expect("select"));
            assert_eq!(selected, numbers_where(|id| (4..8).contains(&id)));
            assert_eq!(selected.len(), 7);
            assert_eq!(delete(&query), 7);
            let mut expected = numbers_where(|id| !(4..8).contains(&id));
            expected.sort_unstable();
            assert_eq!(live(&table), expected);
            assert_eq!(table.select(&query).expect("select"), []);
            // The same rows are gone from the other projections.
            let by_id = table.rows_of("by_id").expect("rows");
            let ids: Vec<&Value> = by_id.iter().map(|row| &row.values[0]).collect();
            assert_eq!(ids, [1, 2, 3, 8, 9, 10, 11].map(Value::Int).each_ref());

            // A range that holds no row, and the same range again.
            let none = Query::new("id")
                .low(End::Included(Value::Int(20)))
                .high(End::Included(Value::Int(30)));
            assert_eq!(delete(&none), 0);
            assert_eq!(delete(&query), 0);
            let upside_down = Query::new("id")
                .low(End::Included(Value::Int(9)))
                .high(End::Included(Value::Int(1)));
            assert_eq!(delete(&upside_down), 0);
            assert_eq!(live(&table), expected);
            assert_eq!(table.counts().deleted_rows, 7);

            // A range on the text projection, and named columns, which
            // play no part.
            let query = Query::new("name")
                .high(End::Included(text("name 02")))
                .columns(["name"]);
            assert_eq!(delete(&query), 2);
            expected.retain(|number| ![2, 5].contains(number));
            assert_eq!(live(&table), expected);

            // No range: every row that is left.
            assert_eq!(delete(&Query::new("id")), 5);
            assert_eq!(live(&table), [] as [u64; 0]);
            assert_eq!(table.counts().deleted_rows, 14);
            assert_eq!(delete(&Query::new("price")), 0);

            assert_eq!(column_file_bytes(folder.path()), before);
        }
    }

    #[test]
    fn delete_refuses_a_query_that_select_refuses_and_deletes_nothing() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = queried_table(folder.path(), 4);
        let queries = [
            Query::new("nothing"),
            Query::new("note"),
            Query::new("id").columns(["price"]),
            Query::new("id").columns(["nothing"]),
            Query::new("id").low(End::Included(Value::Float(1.0))),
            Query::new("id").high(End::NotIncluded(Value::Missing)),
            Query::new("price").low(End::Included(Value::Float(f64::NAN))),
        ];
        let before = everything(&table, folder.path());
        let log = log_len(folder.path());
        for query in queries {
            let by_select = table.select(&query).expect_err("a refused query");
            let by_delete = table.delete(&query).expect_err("a refused query");
            assert!(matches!(by_delete, Error::Query(_)), "{by_delete:?}");
            assert_eq!(by_delete.to_string(), by_select.to_string());
            match (by_select, by_delete) {
                (Error::Query(one), Error::Query(other)) => assert_eq!(one, other),
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(everything(&table, folder.path()), before);
        assert_eq!(log_len(folder.path()), log);
        assert_eq!(table.counts().deleted_rows, 0);
    }

    #[test]
    fn a_delete_is_one_record_for_each_row_in_one_write_and_nothing_for_no_row() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_with_log(folder.path(), true, 1000, 1 << 20, false);
        let rows: Vec<Vec<Value>> = (1..=6).map(|id| typed_row(id, "a", id as f64)).collect();
        table.insert_rows(&rows).expect("insert");
        assert_eq!(table.log().writes, 1);
        let len = log_len(folder.path());

        assert_eq!(table.delete_rows(&[5, 2, 9, 2, 4]).expect("delete"), 3);
        assert_eq!(table.log().writes, 2);
        // A delete whose key is the row number, in ascending order.
        assert_eq!(
            logged(folder.path())[6..],
            [delete(2), delete(4), delete(5)]
        );
        // The length and the checksum, the kind, the key and the
        // sequence number: 25 bytes each.
        assert_eq!(log_len(folder.path()), len + 3 * 25);

        // A call that deletes nothing writes nothing.
        let len = log_len(folder.path());
        assert_eq!(table.delete_rows(&[2, 4, 5, 0, 7]).expect("delete"), 0);
        assert_eq!(table.delete_rows(&[]).expect("delete"), 0);
        let none = Query::new("id").low(End::Included(Value::Int(50)));
        assert_eq!(table.delete(&none).expect("delete"), 0);
        assert_eq!(table.log().writes, 2);
        assert_eq!(log_len(folder.path()), len);

        // The rows of a query go into the log with one write too.
        assert_eq!(table.delete(&Query::new("name")).expect("delete"), 3);
        assert_eq!(table.log().writes, 3);
        assert_eq!(
            logged(folder.path())[9..],
            [delete(1), delete(3), delete(6)]
        );
        // Without `sync_writes` the log was never forced to disk.
        assert_eq!(table.log().forcings, 0);
    }

    #[test]
    fn with_sync_writes_a_delete_forces_the_log_once_and_not_for_no_row() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_with_log(folder.path(), true, 1000, 1 << 20, true);
        let rows: Vec<Vec<Value>> = (1..=6).map(|id| typed_row(id, "a", id as f64)).collect();
        table.insert_rows(&rows).expect("insert");
        assert_eq!(table.log().forcings, 1);
        assert_eq!(table.delete_rows(&[1, 2, 3]).expect("delete"), 3);
        assert_eq!(table.log().forcings, 2);
        assert_eq!(table.delete_rows(&[1, 2, 3, 40]).expect("delete"), 0);
        assert_eq!(table.log().forcings, 2);
        let query = Query::new("id").high(End::Included(Value::Int(5)));
        assert_eq!(table.delete(&query).expect("delete"), 2);
        assert_eq!(table.log().forcings, 3);
    }

    #[test]
    fn after_a_forcing_that_failed_the_table_takes_no_delete() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_with_log(folder.path(), true, 1000, 1 << 20, true);
        for id in 1..=4 {
            table
                .insert(&typed_row(id, "a", id as f64))
                .expect("insert");
        }
        table.log().fail_next_sync = true;
        let error = table.delete_rows(&[2]).expect_err("a forcing that failed");
        assert!(matches!(error, Error::Io(_)), "{error:?}");
        // The record is in the log, so the row is deleted in the table.
        assert_eq!(live(&table), [1, 3, 4]);
        assert_eq!(logged(folder.path())[4..], [delete(2)]);
        let len = log_len(folder.path());
        let error = table.delete_rows(&[3]).expect_err("no more deletes");
        assert!(matches!(error, Error::LogNotForced), "{error:?}");
        let error = table
            .delete(&Query::new("id"))
            .expect_err("no more deletes");
        assert!(matches!(error, Error::LogNotForced), "{error:?}");
        let error = table
            .insert(&typed_row(5, "a", 5.0))
            .expect_err("no more rows");
        assert!(matches!(error, Error::LogNotForced), "{error:?}");
        assert_eq!(live(&table), [1, 3, 4]);
        assert_eq!(log_len(folder.path()), len);
        drop(table);

        // The table that is opened again has the delete, and takes more.
        let table = typed_with_log(folder.path(), false, 1000, 1 << 20, true);
        assert_eq!(live(&table), [1, 3, 4]);
        assert_eq!(deleted_in(folder.path()), [2]);
        assert_eq!(table.delete_rows(&[3]).expect("delete"), 1);
        assert_eq!(live(&table), [1, 4]);
    }

    #[test]
    fn a_delete_that_takes_the_log_past_its_limit_makes_a_save_point() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        // Three rows are 231 bytes of the log, and a delete is 25.
        let table = typed_with_log(folder.path(), true, 1000, 300, false);
        for id in 1..=3 {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
        }
        assert_eq!(table.delete_rows(&[1, 2]).expect("delete"), 2);
        assert_eq!(log_len(folder.path()), EMPTY_LOG_LEN + 3 * 77 + 2 * 25);
        assert!(!folder.path().join("deleted-rows").exists());
        assert_eq!(table.delete_rows(&[3]).expect("delete"), 1);
        assert_eq!(log_len(folder.path()), EMPTY_LOG_LEN);
        assert_eq!(deleted_in(folder.path()), [1, 2, 3]);
        assert_eq!(list_in(folder.path()).next_row, 4);
        assert_eq!(live(&table), [] as [u64; 0]);
        drop(table);

        let table = typed_with_log(folder.path(), false, 1000, 300, false);
        assert_eq!(
            table.counts(),
            Counts {
                deleted_rows: 3,
                ..no_select(3)
            }
        );
        assert_eq!(live(&table), [] as [u64; 0]);
        assert_eq!(table.insert(&typed_row(1, "a", 1.0)).expect("insert"), 4);
    }

    #[test]
    fn a_save_point_writes_the_deleted_rows_in_ascending_order() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        for id in 1..=9 {
            table
                .insert(&typed_row(id, "a", id as f64))
                .expect("insert");
        }
        table.delete_rows(&[8, 3]).expect("delete");
        table.delete_rows(&[5]).expect("delete");
        table.close().expect("close");
        assert_eq!(
            fs::read(folder.path().join("deleted-rows")).expect("read"),
            deleted_rows_file(&[3, 5, 8])
        );
        assert!(!folder.path().join("deleted-rows.tmp").exists());
        assert_eq!(logged(folder.path()), []);

        // A table with no deleted row writes a file with no row.
        let other = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(other.path(), 2, 4);
        table.insert(&typed_row(1, "a", 1.0)).expect("insert");
        table.close().expect("close");
        assert_eq!(
            fs::read(other.path().join("deleted-rows")).expect("read"),
            deleted_rows_file(&[])
        );
        let table = typed_reopened(other.path(), 2, 4);
        assert_eq!(table.counts().deleted_rows, 0);
        assert_eq!(live(&table), [1]);
    }

    #[test]
    fn a_save_point_writes_the_deleted_rows_before_the_list() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        for id in 1..=3 {
            table
                .insert(&typed_row(id, "a", id as f64))
                .expect("insert");
        }
        table.delete_rows(&[2]).expect("delete");
        // The list cannot be written: a folder has its temporary name.
        let blocker = folder.path().join("table-list.tmp");
        fs::create_dir(&blocker).expect("make a folder");
        table.close().expect_err("the list cannot be written");
        // The file of the deleted rows was written before it, and the
        // log was not emptied.
        assert_eq!(deleted_in(folder.path()), [2]);
        assert!(!folder.path().join("table-list").exists());
        assert_eq!(logged(folder.path()).len(), 4);
        fs::remove_dir(&blocker).expect("remove the folder");

        // The delete is in the file and in the log: it is one delete.
        let table = typed_reopened(folder.path(), 2, 4);
        assert_eq!(live(&table), [1, 3]);
        assert_eq!(table.counts().deleted_rows, 1);
        assert_eq!(table.counts().rows_from_log, 3);
        assert_eq!(table.insert(&typed_row(4, "a", 4.0)).expect("insert"), 4);
    }

    #[test]
    fn deletes_that_are_only_in_the_log_are_there_after_a_drop_without_a_close() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = queried_table(folder.path(), 4);
        assert_eq!(table.delete_rows(&[3, 14, 1]).expect("delete"), 3);
        let query = Query::new("id").low(End::Included(Value::Int(10)));
        assert_eq!(table.delete(&query).expect("delete"), 1);
        let rows = typed_rows(&table);
        let expected = live(&table);
        assert_eq!(expected, [2, 4, 5, 6, 8, 9, 10, 11, 12, 13]);
        drop(table);
        // No save point was made: the deletes are in the log alone.
        assert!(!folder.path().join("deleted-rows").exists());
        assert!(!folder.path().join("table-list").exists());
        assert_eq!(
            logged(folder.path())[14..],
            [delete(1), delete(3), delete(14), delete(7)]
        );

        for _ in 0..2 {
            let table = typed_reopened(folder.path(), 4, 3);
            assert_eq!(typed_rows(&table), rows);
            assert_eq!(table.counts().deleted_rows, 4);
            assert_eq!(table.counts().rows_from_log, 14);
            // The open wrote no file of deleted rows.
            assert!(!folder.path().join("deleted-rows").exists());
        }
        let table = typed_reopened(folder.path(), 4, 3);
        // A row that was deleted before the drop is not deleted again.
        assert_eq!(table.delete_rows(&[3, 2]).expect("delete"), 1);
        table.close().expect("close");
        assert_eq!(deleted_in(folder.path()), [1, 2, 3, 7, 14]);
        let table = typed_reopened(folder.path(), 4, 3);
        assert_eq!(table.counts().rows_from_log, 0);
        assert_eq!(live(&table), [4, 5, 6, 8, 9, 10, 11, 12, 13]);
    }

    #[test]
    fn deletes_in_the_file_and_in_the_log_are_there_together() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = queried_table(folder.path(), 4);
        assert_eq!(table.delete_rows(&[2, 9]).expect("delete"), 2);
        table.close().expect("close");
        assert_eq!(deleted_in(folder.path()), [2, 9]);
        let file = fs::read(folder.path().join("deleted-rows")).expect("read");

        // After the close: a delete of a row in a column file, a new row,
        // and a delete of that row, all in the log alone.
        let table = typed_reopened(folder.path(), 4, 3);
        assert_eq!(table.counts().deleted_rows, 2);
        assert_eq!(table.delete_rows(&[2, 5]).expect("delete"), 1);
        assert_eq!(table.insert(&queried_row(20)).expect("insert"), 15);
        assert_eq!(table.insert(&queried_row(21)).expect("insert"), 16);
        assert_eq!(table.delete_rows(&[16]).expect("delete"), 1);
        let rows = typed_rows(&table);
        drop(table);
        assert_eq!(
            fs::read(folder.path().join("deleted-rows")).expect("read"),
            file
        );
        assert_eq!(
            logged(folder.path()),
            [
                delete(5),
                row_record(15, &queried_row(20)),
                row_record(16, &queried_row(21)),
                delete(16),
            ]
        );

        let table = typed_reopened(folder.path(), 4, 3);
        assert_eq!(typed_rows(&table), rows);
        assert_eq!(live(&table), [1, 3, 4, 6, 7, 8, 10, 11, 12, 13, 14, 15]);
        assert_eq!(table.counts().deleted_rows, 4);
        assert_eq!(table.counts().rows_from_log, 2);
        assert_eq!(table.delete_rows(&[2, 5, 9, 16]).expect("delete"), 0);
        table.close().expect("close");
        assert_eq!(deleted_in(folder.path()), [2, 5, 9, 16]);
        let table = typed_reopened(folder.path(), 4, 3);
        assert_eq!(typed_rows(&table), rows);
    }

    #[test]
    fn the_highest_row_was_deleted_and_the_next_row_gets_a_new_number() {
        // After a close, after a drop, and after a drop that follows a
        // close.
        for (close_before, close_after) in [(false, true), (false, false), (true, false)] {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let table = typed_table(folder.path(), 2, 4);
            for id in 1..=5 {
                table
                    .insert(&typed_row(id, "a", id as f64))
                    .expect("insert");
            }
            let table = if close_before {
                table.close().expect("close");
                typed_reopened(folder.path(), 2, 4)
            } else {
                table
            };
            assert_eq!(table.delete_rows(&[5, 4]).expect("delete"), 2);
            if close_after {
                table.close().expect("close");
            } else {
                drop(table);
            }

            let table = typed_reopened(folder.path(), 2, 4);
            assert_eq!(live(&table), [1, 2, 3]);
            // A row with the values of the deleted row 5 is a new row.
            assert_eq!(table.insert(&typed_row(5, "a", 5.0)).expect("insert"), 6);
            assert_eq!(live(&table), [1, 2, 3, 6]);
            assert_eq!(
                table
                    .select(&Query::new("id").low(End::Included(Value::Int(5))))
                    .expect("select"),
                [row(6, [Value::Int(5), text("note 5")])]
            );
            drop(table);
            let table = typed_reopened(folder.path(), 2, 4);
            assert_eq!(live(&table), [1, 2, 3, 6]);
            assert_eq!(table.insert(&typed_row(5, "a", 5.0)).expect("insert"), 7);
        }
    }

    #[test]
    fn a_row_inserted_after_a_delete_gets_a_new_row_number() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        assert_eq!(table.insert(&typed_row(1, "a", 1.0)).expect("insert"), 1);
        assert_eq!(table.delete_rows(&[1]).expect("delete"), 1);
        assert_eq!(table.insert(&typed_row(1, "a", 1.0)).expect("insert"), 2);
        assert_eq!(table.delete(&Query::new("id")).expect("delete"), 1);
        let numbers = table
            .insert_rows(&[typed_row(1, "a", 1.0), typed_row(1, "a", 1.0)])
            .expect("insert");
        assert_eq!(numbers, [3, 4]);
        assert_eq!(live(&table), [3, 4]);
        assert_eq!(table.counts().deleted_rows, 2);
    }

    #[test]
    fn no_row_gets_a_number_of_the_file_of_deleted_rows() {
        // The file names rows the table does not have: the rows of a log
        // that a power cut took.
        let folder = tempfile::tempdir().expect("a temporary folder");
        drop(typed_table(folder.path(), 2, 4));
        fs::write(
            folder.path().join("deleted-rows"),
            deleted_rows_file(&[2, 7]),
        )
        .expect("write");
        let table = typed_reopened(folder.path(), 2, 4);
        assert_eq!(table.counts().deleted_rows, 2);
        assert_eq!(table.insert(&typed_row(1, "a", 1.0)).expect("insert"), 8);
        assert_eq!(live(&table), [8]);
    }

    #[test]
    fn a_folder_without_the_file_has_no_deleted_rows() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = queried_table(folder.path(), 4);
        table.delete_rows(&[1]).expect("delete");
        let rows = table.rows_of("by_id").expect("rows").len();
        table.close().expect("close");
        fs::remove_file(folder.path().join("deleted-rows")).expect("remove");
        let table = typed_reopened(folder.path(), 4, 3);
        assert_eq!(table.counts().deleted_rows, 0);
        assert_eq!(table.rows_of("by_id").expect("rows").len(), rows + 1);
    }

    /// Opens the folder of a table that was closed with deleted rows and
    /// has the leftovers of a crash, with `bytes` as its file of deleted
    /// rows, and checks that the open is refused and changes no file.
    fn open_with_deleted_rows(bytes: &[u8]) -> DeletedRowsError {
        let folder = tempfile::tempdir().expect("a temporary folder");
        closed_with_leftovers(folder.path());
        fs::write(folder.path().join("deleted-rows"), bytes).expect("write");
        let before = files(folder.path());
        let error = Table::open(folder.path()).expect_err("a file that cannot be used");
        assert_eq!(files(folder.path()), before);
        assert!(error
            .to_string()
            .starts_with("the file of the deleted rows: "));
        match error {
            Error::DeletedRows(error) => error,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn open_refuses_a_file_of_deleted_rows_it_cannot_use_and_changes_nothing() {
        let bytes = deleted_rows_file(&[1, 3, 4]);
        for len in [0, 1, 7, 8, 11, 12, 19, 20, 27, 44, bytes.len() - 1] {
            assert_eq!(
                open_with_deleted_rows(&bytes[..len]),
                DeletedRowsError::Truncated,
                "cut to {len} bytes"
            );
        }
        // A byte of the number of rows, of a row number, and the last
        // byte, of the checksum.
        for at in [12, 20, 37, bytes.len() - 1] {
            let mut changed = bytes.clone();
            changed[at] ^= 0x01;
            assert_eq!(
                open_with_deleted_rows(&changed),
                DeletedRowsError::ChecksumMismatch,
                "byte {at}"
            );
        }
        let mut wrong_marker = bytes.clone();
        wrong_marker[0] = b'Q';
        assert_eq!(
            open_with_deleted_rows(&wrong_marker),
            DeletedRowsError::BadMarker
        );
        let mut unknown_version = bytes.clone();
        unknown_version[8] = 2;
        assert_eq!(
            open_with_deleted_rows(&unknown_version),
            DeletedRowsError::UnknownVersion(2)
        );
        assert_eq!(
            open_with_deleted_rows(&deleted_rows_file(&[1, 4, 3])),
            DeletedRowsError::NotAscending { row: 3 }
        );
        assert_eq!(
            open_with_deleted_rows(&deleted_rows_file(&[3, 3])),
            DeletedRowsError::NotAscending { row: 3 }
        );

        // The file as it was written is read.
        let folder = tempfile::tempdir().expect("a temporary folder");
        closed_with_leftovers(folder.path());
        fs::write(folder.path().join("deleted-rows"), &bytes).expect("write");
        let table = typed_reopened(folder.path(), 2, 4);
        assert_eq!(live(&table), [2]);
    }

    #[test]
    fn a_delete_of_the_log_needs_no_row_of_the_log() {
        // A crash between the writing of the list and the emptying of the
        // log leaves the records of rows that are in the column files.
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        for id in 1..=3 {
            table
                .insert(&typed_row(id, "a", id as f64))
                .expect("insert");
        }
        table.delete_rows(&[2]).expect("delete");
        let log = fs::read(folder.path().join("log")).expect("read");
        table.close().expect("close");
        fs::write(folder.path().join("log"), log).expect("write");

        let table = typed_reopened(folder.path(), 2, 4);
        assert_eq!(table.counts().rows_from_log, 0);
        assert_eq!(table.counts().deleted_rows, 1);
        assert_eq!(live(&table), [1, 3]);
        assert_eq!(table.insert(&typed_row(4, "a", 4.0)).expect("insert"), 4);
    }

    #[test]
    fn insert_rows_that_writes_files_keeps_the_deleted_rows() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        table.insert(&typed_row(1, "a", 1.0)).expect("insert");
        table.delete_rows(&[1]).expect("delete");
        // This list fills buckets, and is inserted into a copy first.
        let rows: Vec<Vec<Value>> = (2..=6).map(|id| typed_row(id, "a", id as f64)).collect();
        assert_eq!(table.insert_rows(&rows).expect("insert").len(), 5);
        assert_eq!(live(&table), [2, 3, 4, 5, 6]);
        assert_eq!(table.counts().deleted_rows, 1);

        // And when no file can be written, and no row is inserted.
        let blocker = folder
            .path()
            .join(column_file_name(table.state().next_file));
        fs::create_dir(&blocker).expect("make a folder");
        table.insert_rows(&rows).expect_err("no file is written");
        assert_eq!(live(&table), [2, 3, 4, 5, 6]);
        assert_eq!(table.counts().deleted_rows, 1);
    }

    /// A table whose projection `by_id` has an `int`, a `float` and a
    /// `text` column that are not indexed, with buckets of 4 rows, and six
    /// rows: four in a column file and two in an open bucket. Some have
    /// no value in a column, and row 6 has none in all three.
    fn measured(folder: &Path) -> Table {
        let description = Description::new(
            [
                TableColumn::new("id", ColumnType::Int),
                TableColumn::new("size", ColumnType::Int),
                TableColumn::new("weight", ColumnType::Float),
                TableColumn::new("label", ColumnType::Text),
                TableColumn::new("other", ColumnType::Int),
            ],
            [
                Projection::new("by_id", ["id", "size", "weight", "label"], "id"),
                Projection::new("by_other", ["other"], "other"),
            ],
        )
        .expect("a description");
        let options = Options {
            bucket_rows: 4,
            max_open_buckets: 1,
            ..Options::default()
        };
        let table = Table::create_with(folder, description, options).expect("create");
        let rows = [
            (Value::Int(10), Value::Float(0.5), text("b")),
            (Value::Missing, Value::Float(1.5), Value::Missing),
            (Value::Int(30), Value::Missing, text("a")),
            (Value::Int(-5), Value::Float(0.25), text("c")),
            (Value::Int(7), Value::Float(2.0), text("ab")),
            (Value::Missing, Value::Missing, Value::Missing),
        ];
        for (id, (size, weight, label)) in (1..).zip(rows) {
            let values = [Value::Int(id), size, weight, label, Value::Int(id * 100)];
            table.insert(&values).expect("insert");
        }
        assert_eq!(table.counts(), no_select(2));
        table
    }

    /// The six of the column `column`.
    fn six(column: &str) -> [Aggregate; 6] {
        [
            Aggregate::Count,
            Aggregate::CountOf(column.to_string()),
            Aggregate::Sum(column.to_string()),
            Aggregate::Min(column.to_string()),
            Aggregate::Max(column.to_string()),
            Aggregate::Avg(column.to_string()),
        ]
    }

    fn ids(low: i64, high: i64) -> Query {
        Query::new("id")
            .low(End::Included(Value::Int(low)))
            .high(End::Included(Value::Int(high)))
    }

    #[test]
    fn aggregate_gives_each_of_the_six_of_an_int_and_of_a_float_column() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = measured(folder.path());
        let all = Query::new("id");
        // The rows 2 and 6 have no size, and the rows 3 and 6 no weight.
        assert_eq!(
            table.aggregate(&all, &six("size")).expect("aggregate"),
            [
                Value::Int(6),
                Value::Int(4),
                Value::Int(42),
                Value::Int(-5),
                Value::Int(30),
                Value::Float(10.5),
            ]
        );
        let sum = 0.5 + 1.5 + 0.25 + 2.0;
        assert_eq!(
            table.aggregate(&all, &six("weight")).expect("aggregate"),
            [
                Value::Int(6),
                Value::Int(4),
                Value::Float(sum),
                Value::Float(0.25),
                Value::Float(2.0),
                Value::Float(sum / 4.0),
            ]
        );
        // The indexed column has a value in every row.
        assert_eq!(
            table.aggregate(&all, &six("id")).expect("aggregate"),
            [
                Value::Int(6),
                Value::Int(6),
                Value::Int(21),
                Value::Int(1),
                Value::Int(6),
                Value::Float(3.5),
            ]
        );
    }

    #[test]
    fn aggregate_counts_a_text_column_and_gives_its_lowest_and_highest_by_the_bytes() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = measured(folder.path());
        let label = || "label".to_string();
        let list = [
            Aggregate::Max(label()),
            Aggregate::CountOf(label()),
            Aggregate::Min(label()),
        ];
        assert_eq!(
            table
                .aggregate(&Query::new("id"), &list)
                .expect("aggregate"),
            [text("c"), Value::Int(4), text("a")]
        );
    }

    #[test]
    fn aggregate_gives_several_of_several_columns_in_the_order_of_the_list() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = measured(folder.path());
        let list = [
            Aggregate::Max("weight".to_string()),
            Aggregate::Sum("size".to_string()),
            Aggregate::Count,
            Aggregate::Min("label".to_string()),
            Aggregate::Sum("size".to_string()),
            Aggregate::Count,
            Aggregate::CountOf("weight".to_string()),
        ];
        assert_eq!(
            table.aggregate(&ids(1, 4), &list).expect("aggregate"),
            [
                Value::Float(1.5),
                Value::Int(35),
                Value::Int(4),
                text("a"),
                Value::Int(35),
                Value::Int(4),
                Value::Int(3),
            ]
        );
    }

    #[test]
    fn aggregate_is_over_the_range_and_the_conditions_without_the_deleted_rows() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = measured(folder.path());
        // The rows 3, 4 and 5: one of a file and one of an open bucket.
        assert_eq!(
            table
                .aggregate(&ids(3, 5), &six("size"))
                .expect("aggregate"),
            [
                Value::Int(3),
                Value::Int(3),
                Value::Int(32),
                Value::Int(-5),
                Value::Int(30),
                Value::Float(32.0 / 3.0),
            ]
        );
        // A condition on another column than the one that is added: the
        // rows 1, 2 and 5 pass it, and row 2 has no size.
        let heavy =
            Query::new("id").condition("weight", Comparison::GreaterOrEqual, Value::Float(0.5));
        assert_eq!(
            table.aggregate(&heavy, &six("size")).expect("aggregate"),
            [
                Value::Int(3),
                Value::Int(2),
                Value::Int(17),
                Value::Int(7),
                Value::Int(10),
                Value::Float(8.5),
            ]
        );
        // The named columns of the query play no part.
        let named = heavy.clone().columns(["label"]);
        assert_eq!(
            table.aggregate(&named, &six("size")).expect("aggregate"),
            table.aggregate(&heavy, &six("size")).expect("aggregate")
        );
        // A range and a condition, and then two deleted rows: one of a
        // file and one of an open bucket.
        let query = ids(2, 6).condition("size", Comparison::Greater, Value::Int(-100));
        assert_eq!(
            table.aggregate(&query, &six("size")).expect("aggregate")[..3],
            [Value::Int(3), Value::Int(3), Value::Int(32)]
        );
        assert_eq!(table.delete_rows(&[3, 5]).expect("delete"), 2);
        assert_eq!(
            table.aggregate(&query, &six("size")).expect("aggregate"),
            [
                Value::Int(1),
                Value::Int(1),
                Value::Int(-5),
                Value::Int(-5),
                Value::Int(-5),
                Value::Float(-5.0),
            ]
        );
        assert_eq!(
            table
                .aggregate(&Query::new("id"), &six("weight"))
                .expect("aggregate")[..3],
            [Value::Int(4), Value::Int(3), Value::Float(0.5 + 1.5 + 0.25)]
        );
    }

    #[test]
    fn aggregate_over_no_row_and_over_rows_with_no_value_gives_0_and_missing() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = measured(folder.path());
        let nothing = |count: i64| {
            [
                Value::Int(count),
                Value::Int(0),
                Value::Missing,
                Value::Missing,
                Value::Missing,
                Value::Missing,
            ]
        };
        for column in ["size", "weight", "label"] {
            let list: Vec<Aggregate> = six(column)
                .into_iter()
                .filter(|one| column != "label" || !matches!(one.name(), "sum" | "avg"))
                .collect();
            let expected = |count: i64| {
                let mut values = nothing(count).to_vec();
                values.truncate(list.len());
                values
            };
            // No row is in the range, and a range with its ends the wrong
            // way round holds none.
            for query in [ids(100, 200), ids(5, 2)] {
                assert_eq!(
                    table.aggregate(&query, &list).expect("aggregate"),
                    expected(0),
                    "{column}"
                );
            }
            // No row passes the condition.
            let none = Query::new("id").condition("id", Comparison::Less, Value::Int(0));
            assert_eq!(
                table.aggregate(&none, &list).expect("aggregate"),
                expected(0)
            );
            // Row 6 is the one row of the range, and it has no value.
            assert_eq!(
                table.aggregate(&ids(6, 6), &list).expect("aggregate"),
                expected(1),
                "{column}"
            );
        }
        // A table with no row at all.
        let empty = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(empty.path(), 4, 1);
        assert_eq!(
            table
                .aggregate(&Query::new("price"), &six("count"))
                .expect("aggregate"),
            nothing(0)
        );
    }

    #[test]
    fn a_sum_that_does_not_fit_names_its_column_and_the_average_of_the_same_rows_is_right() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 1);
        // The column `count` of a row of `typed` is ten times its id.
        let id = i64::MAX / 10;
        for price in [1.0, 2.0, 3.0] {
            table.insert(&typed_row(id, "a", price)).expect("insert");
        }
        let query = Query::new("price");
        let sum = [Aggregate::Count, Aggregate::Sum("count".to_string())];
        let error = table.aggregate(&query, &sum).expect_err("a sum");
        assert!(
            matches!(&error, Error::SumTooLarge(column) if column == "count"),
            "{error:?}"
        );
        assert_eq!(
            error.to_string(),
            "the sum of the column \"count\" does not fit a whole number of 64 bits"
        );
        let exact = 3 * i128::from(id * 10);
        assert!(i64::try_from(exact).is_err());
        assert_eq!(
            table
                .aggregate(&query, &[Aggregate::Avg("count".to_string())])
                .expect("aggregate"),
            [Value::Float(exact as f64 / 3.0)]
        );
        // The sum of one of the rows fits.
        let one = query.high(End::Included(Value::Float(1.0)));
        assert_eq!(
            table.aggregate(&one, &sum).expect("aggregate"),
            [Value::Int(1), Value::Int(id * 10)]
        );
    }

    #[test]
    fn the_values_of_a_float_column_are_added_in_the_order_of_the_answer() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let description = Description::new(
            [
                TableColumn::new("id", ColumnType::Int),
                TableColumn::new("weight", ColumnType::Float),
            ],
            [Projection::new("all", ["id", "weight"], "id")],
        )
        .expect("a description");
        let options = Options {
            bucket_rows: 3,
            max_open_buckets: 1,
            ..Options::default()
        };
        let table = Table::create_with(folder.path(), description, options).expect("create");
        // In the order of the inserts the sum is 0.0, and in the order of
        // the answer 1.0. Two rows have the id 3: the one with the lower
        // row number is added first, and the other way round the sum is
        // 0.0 too.
        for (id, weight) in [(3, -1e16), (2, 1.0), (3, 1.0), (1, 1e16)] {
            table
                .insert(&[Value::Int(id), Value::Float(weight)])
                .expect("insert");
        }
        assert_eq!(((-1e16 + 1.0) + 1.0) + 1e16, 0.0);
        assert_eq!(((1e16 + 1.0) + 1.0) + -1e16, 0.0);
        assert_eq!(((1e16 + 1.0) + -1e16) + 1.0, 1.0);
        let list = [
            Aggregate::Sum("weight".to_string()),
            Aggregate::Avg("weight".to_string()),
        ];
        assert_eq!(
            table
                .aggregate(&Query::new("id"), &list)
                .expect("aggregate"),
            [Value::Float(1.0), Value::Float(0.25)]
        );
    }

    #[test]
    fn each_refused_aggregate_has_its_message_and_reads_no_file() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = measured(folder.path());
        let all = Query::new("id");
        let refused: [(Query, Vec<Aggregate>, &str); 8] = [
            (
                all.clone(),
                vec![],
                "what to compute is refused: the list of what to compute is empty",
            ),
            (
                all.clone(),
                vec![Aggregate::Count, Aggregate::Min("length".to_string())],
                "what to compute is refused: it names the column \"length\", \
                 and the table has no such column",
            ),
            (
                all.clone(),
                vec![Aggregate::CountOf("other".to_string())],
                "what to compute is refused: it names the column \"other\", which is in \
                 the projection \"by_other\", and the query is on the projection \"by_id\"",
            ),
            (
                Query::new("other"),
                vec![Aggregate::Sum("size".to_string())],
                "what to compute is refused: it names the column \"size\", which is in \
                 the projection \"by_id\", and the query is on the projection \"by_other\"",
            ),
            (
                all.clone(),
                vec![Aggregate::Sum("label".to_string())],
                "what to compute is refused: the column \"label\" is of the type text, \
                 which has no sum",
            ),
            (
                all.clone(),
                vec![Aggregate::Avg("label".to_string())],
                "what to compute is refused: the column \"label\" is of the type text, \
                 which has no avg",
            ),
            // A query that `select` refuses is refused first, with the
            // error of `select`.
            (
                Query::new("size"),
                vec![],
                "the query is refused: the column \"size\" is not the indexed column of a \
                 projection: it is in the projection \"by_id\", whose indexed column is \"id\"",
            ),
            (
                all.clone().low(End::Included(text("a"))),
                vec![Aggregate::Count],
                "the query is refused: the indexed column \"id\" is of the type int, \
                 and the low end of the range is of the type text",
            ),
        ];
        for (query, list, message) in refused {
            let error = table.aggregate(&query, &list).expect_err("refused");
            assert_eq!(error.to_string(), message);
            match (&error, table.select(&query)) {
                (Error::Query(one), Err(Error::Query(other))) => assert_eq!(*one, other),
                (Error::Aggregate(_), Ok(_)) => {}
                (_, selected) => panic!("{error:?} and {selected:?}"),
            }
        }
        // The kinds of the list.
        let kind = |list: &[Aggregate]| match table.aggregate(&all, list) {
            Err(Error::Aggregate(error)) => error,
            other => panic!("{other:?}"),
        };
        assert_eq!(kind(&[]), AggregateError::Empty);
        assert_eq!(
            kind(&[Aggregate::Max("length".to_string())]),
            AggregateError::UnknownColumn("length".to_string())
        );
        assert_eq!(
            kind(&[Aggregate::Max("other".to_string())]),
            AggregateError::OtherProjection {
                column: "other".to_string(),
                projection: "by_other".to_string(),
                queried: "by_id".to_string(),
            }
        );
        assert_eq!(
            kind(&[Aggregate::Sum("label".to_string())]),
            AggregateError::Text {
                aggregate: "sum",
                column: "label".to_string(),
            }
        );
        // The selects of this test that were answered read the files; no
        // aggregate did.
        let before = table.counts();
        table.aggregate(&all, &[]).expect_err("refused");
        table
            .aggregate(&all, &[Aggregate::Avg("label".to_string())])
            .expect_err("refused");
        assert_eq!(table.counts(), before);
    }

    #[test]
    fn a_count_reads_the_indexed_column_and_the_row_numbers_and_no_other_column() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = three_files(folder.path());
        // The columns of the one projection are `note`, `id`, which is
        // indexed, `price` and `long`. The second file has the ids 5 to 8.
        let second = folder.path().join("columns-000002");
        let read_by = |read: &dyn Fn()| {
            let before = table.counts();
            read();
            let after = table.counts();
            assert_eq!(after.files_read_by_select - before.files_read_by_select, 1);
            after.column_bytes_read_by_select - before.column_bytes_read_by_select
        };
        let query = ids(6, 7);
        let by_select = read_by(&|| {
            assert_eq!(table.select(&query).expect("select").len(), 2);
        });
        assert_eq!(by_select, bytes_of_parts(&second, true, &[0, 1, 2, 3]));

        let aggregate = |query: &Query, list: &[Aggregate], expected: &[Value]| {
            assert_eq!(table.aggregate(query, list).expect("aggregate"), expected);
        };
        let by_count = read_by(&|| aggregate(&query, &[Aggregate::Count], &[Value::Int(2)]));
        assert_eq!(by_count, bytes_of_parts(&second, true, &[1]));
        assert!(by_count * 2 < by_select, "{by_count} and {by_select}");

        // The named columns of the query are not read for it.
        let named = query.clone().columns(["long", "note"]);
        let by_named = read_by(&|| aggregate(&named, &[Aggregate::Count], &[Value::Int(2)]));
        assert_eq!(by_named, by_count);

        // A column the list names is read, once, and so is the column of
        // a condition.
        let price = || "price".to_string();
        let list = [
            Aggregate::Sum(price()),
            Aggregate::Count,
            Aggregate::Max(price()),
        ];
        let expected = [Value::Float(13.0), Value::Int(2), Value::Float(7.0)];
        let by_sum = read_by(&|| aggregate(&query, &list, &expected));
        assert_eq!(by_sum, bytes_of_parts(&second, true, &[1, 2]));
        let with_condition = query
            .clone()
            .condition("note", Comparison::Equal, text("note 6"));
        let by_condition = read_by(&|| {
            aggregate(
                &with_condition,
                &[Aggregate::Sum(price())],
                &[Value::Float(6.0)],
            )
        });
        assert_eq!(by_condition, bytes_of_parts(&second, true, &[0, 1, 2]));
    }
}
