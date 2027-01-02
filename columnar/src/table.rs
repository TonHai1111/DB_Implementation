//! The table: a folder with the description of a table in it, and rows.
//!
//! [`Table::create`] makes a table on a folder from a [`Description`], and
//! [`Table::open`] opens the table of a folder. [`Table::insert`] and
//! [`Table::insert_rows`] insert rows, [`Table::rows_of`] reads a
//! projection back whole, and [`Table::select`] answers a [`Query`]: the
//! rows of one projection whose indexed value is in a range, with the
//! columns the query names.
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
//! For now a table does not remember its rows when it is opened again:
//! nothing in the folder says which column file belongs to which
//! projection, and the rows of the open buckets are in memory only. So
//! `open` gives an empty table, and removes the column files it finds in
//! the folder: the files with exactly the name of a column file, with or
//! without `.tmp` at the end. Any other file, and every folder, stays.
//!
//! # Several threads
//!
//! Every function of a table takes `&self`, so a table can be shared
//! between threads. The state of the table, its rows and its numbers, is
//! behind one lock: one function runs at a time, and the others wait.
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
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use crate::description_file::{self, read_description, write_description};
use crate::projection_rows::{column_file_name, is_column_file_name, ProjectionRows, SelectCounts};
use crate::{
    Description, End, Error, Options, Projection, Query, QueryError, RangeEnd, Row, RowError, Value,
};

/// The name of the lock file in the table's folder.
const LOCK_FILE_NAME: &str = "lock";

/// What a panic says when a thread finds the lock of the table's state
/// poisoned: another thread panicked while it held it.
const LOCK_POISONED: &str = "a thread panicked while it held the lock of the table";

/// Counts of a table, from [`Table::counts`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Counts {
    /// The column files of the table on disk now, of all its projections.
    pub column_files: u64,
    /// The column files [`Table::select`] opened since the table was
    /// opened. A file counts once for every query that opened it.
    pub files_read_by_select: u64,
    /// The bytes [`Table::select`] read from the column files it opened,
    /// since the table was opened: of each file its header and directory,
    /// and the parts that were read.
    pub column_bytes_read_by_select: u64,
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
    /// The lock file of the folder. The table holds the lock on it for as
    /// long as it has the file.
    _lock: File,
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
    /// What `select` has read since the table was opened.
    select_counts: SelectCounts,
}

impl State {
    /// Writes every open bucket that is full as a column file.
    fn write_full(&mut self, folder: &Path) -> Result<(), Error> {
        for projection in &mut self.projections {
            projection.write_full(folder, &mut self.next_file)?;
        }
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
        for projection in &mut self.projections {
            projection.add(row_number, values);
        }
        self.next_row += 1;
        self.write_full(folder)?;
        Ok(row_number)
    }
}

impl Table {
    /// Makes a table with the description `description` on `folder`, with
    /// the default [`Options`], and opens it. The folder is made when it
    /// is missing, and so are the folders above it.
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
    /// Fails with [`Error::ZeroBucketRows`] or
    /// [`Error::ZeroMaxOpenBuckets`] when one of the two settings is 0,
    /// before anything is read or changed.
    pub fn create_with(
        folder: impl AsRef<Path>,
        description: Description,
        options: Options,
    ) -> Result<Table, Error> {
        check_options(&options)?;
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
        Ok(Table::new(folder, description, &options, lock))
    }

    /// Opens the table in `folder`, with the default [`Options`].
    ///
    /// For now a table does not remember its rows when it is opened again:
    /// `open` gives an empty table, whose first row gets the row number 1
    /// again, and removes the column files it finds in the folder: the
    /// files with exactly the name of a column file, `columns-` and a
    /// number of six digits, with or without `.tmp` at the end. A file
    /// with any other name stays, and so does every folder. The table's
    /// list and the log, which let a table be opened with its rows, are
    /// still to come.
    ///
    /// Fails with [`Error::NoTable`] on a folder that is missing or holds
    /// no table, and creates nothing. Fails with [`Error::InUse`] when a
    /// table is open on the folder, and with [`Error::DescriptionFile`]
    /// when the description of the table cannot be used. Nothing in the
    /// folder is changed then.
    pub fn open(folder: impl AsRef<Path>) -> Result<Table, Error> {
        Table::open_with(folder, Options::default())
    }

    /// Opens the table in `folder` as [`Table::open`] does, with the
    /// settings `options`.
    ///
    /// Fails with [`Error::ZeroBucketRows`] or
    /// [`Error::ZeroMaxOpenBuckets`] when one of the two settings is 0,
    /// before anything is read or changed.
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
        remove_column_files(folder)?;
        Ok(Table::new(folder, description, &options, lock))
    }

    /// An empty table on `folder`, whose lock is held through `lock`. The
    /// kind of every projection is chosen here, from the description.
    fn new(folder: &Path, description: Description, options: &Options, lock: File) -> Table {
        let projections: Vec<ProjectionRows> = description
            .projections()
            .iter()
            .map(|projection| ProjectionRows::new(&description, projection, options))
            .collect();
        let indexed = description
            .columns()
            .iter()
            .map(|column| {
                description
                    .projections()
                    .iter()
                    .any(|projection| projection.indexed() == column.name())
            })
            .collect();
        Table {
            description,
            folder: folder.to_path_buf(),
            indexed,
            state: Mutex::new(State {
                next_row: 1,
                next_file: 1,
                projections,
                select_counts: SelectCounts::default(),
            }),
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
    /// Fails with [`Error::Io`] when a bucket the row filled cannot be
    /// written as a column file. The row is in the table then, in every
    /// projection, with the next row number, and the bucket stays in
    /// memory: the next insert writes it before it does anything else, and
    /// fails, with the table unchanged, when it still cannot.
    pub fn insert(&self, values: &[Value]) -> Result<u64, Error> {
        self.check_row(values).map_err(Error::Row)?;
        let mut state = self.state();
        state.write_full(&self.folder)?;
        state.insert(&self.folder, values)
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
    /// Fails with [`Error::Io`] when a bucket cannot be written as a
    /// column file. All or none holds then too: no row of the list is in
    /// the table, the column files that were written for the list are
    /// removed, and the next row gets the row number it would have got
    /// before the call. So the same list can be inserted again.
    pub fn insert_rows(&self, rows: &[Vec<Value>]) -> Result<Vec<u64>, Error> {
        for (at, values) in rows.iter().enumerate() {
            self.check_row(values)
                .map_err(|error| Error::RowOfList { row: at + 1, error })?;
        }
        let mut state = self.state();
        state.write_full(&self.folder)?;
        if rows.len() < state.room() {
            // The list fills no bucket, so no file is written and nothing
            // can fail.
            return rows
                .iter()
                .map(|values| state.insert(&self.folder, values))
                .collect();
        }
        // The list goes into a copy of the state, which takes the place of
        // the state only when every file was written.
        let mut with_the_list = state.clone();
        let inserted: Result<Vec<u64>, Error> = rows
            .iter()
            .map(|values| with_the_list.insert(&self.folder, values))
            .collect();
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
                Err(error)
            }
        }
    }

    /// Every row of the projection with the name `projection`, from its
    /// column files and from its open buckets: the row number and the
    /// values of all columns of the projection, in their order. The rows
    /// are sorted by the indexed value, and rows with equal values by
    /// their row numbers.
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
        self.state().projections[at].rows(&self.folder)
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
        }
    }

    /// The rows that `query` asks for: the rows of one projection whose
    /// indexed value is in the range of the query, each with its row
    /// number and the values of the columns the query names, in the order
    /// it names them. A query that names no columns gets all columns of
    /// the projection in their order. The rows are in the order of the
    /// indexed value, lowest first, and rows with equal values in the
    /// order of their row numbers. Rows in column files and rows in open
    /// buckets are in the answer alike.
    ///
    /// The index of the projection gives the column files whose range of
    /// indexed values overlaps the range of the query, and no other file
    /// is opened. From a file the indexed column is read first; the row
    /// numbers and the named columns are read only when the file has a row
    /// in the range, and no other column is read. [`Table::counts`] says
    /// how many files and bytes that was. A range whose low end is above
    /// its high end gives an empty answer and reads no file.
    ///
    /// A query is refused with [`Error::Query`], and no file is read: when
    /// the table has no column with the name of the first column, or of a
    /// named one; when the first column is not the indexed column of a
    /// projection; when a named column is in another projection; and when
    /// the value of an end of the range has another type than the indexed
    /// column, or is [`Value::Missing`] or "not a number". Fails with
    /// [`Error::ColumnFile`] when a column file cannot be read.
    pub fn select(&self, query: &Query) -> Result<Vec<Row>, Error> {
        let (projection, wanted) = self.check_query(query).map_err(Error::Query)?;
        let mut state = self.state();
        let State {
            projections,
            select_counts,
            ..
        } = &mut *state;
        projections[projection].select(
            &self.folder,
            (&query.low, &query.high),
            &wanted,
            select_counts,
        )
    }

    /// Checks a query against the description of the table. Returns the
    /// place of the projection the query is on, and the positions in that
    /// projection of the columns of the answer.
    fn check_query(&self, query: &Query) -> Result<(usize, Vec<usize>), QueryError> {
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
        let column_type = self
            .description
            .columns()
            .iter()
            .find(|column| column.name() == query.indexed)
            .expect("a projection names columns of its table")
            .column_type();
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
        Ok((at, wanted))
    }

    /// The state of the table, with its lock held.
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect(LOCK_POISONED)
    }

    /// Checks the values of one row against the columns of the table.
    fn check_row(&self, values: &[Value]) -> Result<(), RowError> {
        let columns = self.description.columns();
        if values.len() != columns.len() {
            return Err(RowError::WrongCount {
                values: values.len(),
                columns: columns.len(),
            });
        }
        for ((column, value), &indexed) in columns.iter().zip(values).zip(&self.indexed) {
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

/// Checks the settings of a table: neither of the two is 0.
fn check_options(options: &Options) -> Result<(), Error> {
    if options.bucket_rows == 0 {
        return Err(Error::ZeroBucketRows);
    }
    if options.max_open_buckets == 0 {
        return Err(Error::ZeroMaxOpenBuckets);
    }
    Ok(())
}

/// Removes every column file in `folder`, and every column file that was
/// being written: the regular files with exactly the name of a column
/// file, with or without `.tmp` at the end. A file with any other name
/// stays, and so does every folder.
fn remove_column_files(folder: &Path) -> io::Result<()> {
    for entry in fs::read_dir(folder)? {
        let entry = entry?;
        let has_the_name = entry.file_name().to_str().is_some_and(is_column_file_name);
        if has_the_name && entry.file_type()?.is_file() {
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
    use crate::{ColumnType, DescriptionFileError, TableColumn};
    use pli_engine::{open_column_file, ColumnValue};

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
        assert_eq!(names(folder.path()), ["lock", "table-description"]);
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
        assert_eq!(names(folder.path()), ["lock", "table-description"]);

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

    #[test]
    fn a_table_that_is_opened_again_is_empty_and_its_column_files_are_removed() {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let table = typed_table(folder.path(), 2, 4);
        for id in 1..=5 {
            table.insert(&typed_row(id, "a", 1.0)).expect("insert");
        }
        assert_eq!(table.counts(), no_select(6));
        table.close().expect("close");
        // A column file that was being written, and a file of another kind.
        fs::write(folder.path().join("columns-000007.tmp"), b"half").expect("write");
        fs::write(folder.path().join("notes.txt"), b"kept").expect("write");
        assert_eq!(names(folder.path()).len(), 10);

        let options = Options {
            bucket_rows: 2,
            max_open_buckets: 4,
        };
        let table = Table::open_with(folder.path(), options).expect("open");
        assert_eq!(
            names(folder.path()),
            ["lock", "notes.txt", "table-description"]
        );
        assert_eq!(table.counts(), no_select(0));
        for name in ["by_id", "by_price", "by_name"] {
            assert_eq!(table.rows_of(name).expect("rows"), []);
        }
        // The row numbers and the numbers of the files start again.
        assert_eq!(table.insert(&typed_row(1, "a", 1.0)).expect("insert"), 1);
        assert_eq!(table.insert(&typed_row(2, "a", 1.0)).expect("insert"), 2);
        assert!(folder.path().join("columns-000001").exists());
        assert_eq!(table.rows_of("by_id").expect("rows").len(), 2);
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
            .chain(&["lock", "table-description"])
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
        assert_eq!(before.len(), 5);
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
}
