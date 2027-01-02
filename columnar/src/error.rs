//! What can go wrong with a table.

use std::fmt;
use std::io;

use pli_engine::{ColumnFileError, ColumnType, LogError};

use crate::{DeletedRowsError, DescriptionFileError, LogRecordError, TableListError};

/// The error of every `Table` function.
#[derive(Debug)]
pub enum Error {
    /// Reading or writing the table's folder failed.
    Io(io::Error),
    /// The table is in use: a table is open on the folder, in this program
    /// or in another, and holds the lock on it. Nothing in the folder was
    /// read or changed. The folder can be opened when that table is closed
    /// or dropped, or when its program has ended.
    InUse,
    /// The folder holds no table, or is not there. Only
    /// [`Table::open`](crate::Table::open) returns this. Nothing was
    /// created or changed.
    NoTable,
    /// The folder already holds a table. Only
    /// [`Table::create`](crate::Table::create) returns this. Nothing was
    /// changed.
    TableExists,
    /// The folder holds no table, and it is not empty: it has a file or a
    /// folder in it. Only [`Table::create`](crate::Table::create) returns
    /// this. Nothing was changed.
    FolderNotEmpty,
    /// The description file of the table cannot be used.
    DescriptionFile(DescriptionFileError),
    /// The table's list, the file `table-list`, cannot be used. Only
    /// [`Table::open`](crate::Table::open) returns this. Nothing in the
    /// folder was changed.
    TableList(TableListError),
    /// The file of the deleted rows of the table, the file
    /// `deleted-rows`, cannot be used. Only
    /// [`Table::open`](crate::Table::open) returns this. Nothing in the
    /// folder was changed.
    DeletedRows(DeletedRowsError),
    /// The table's list names the column file with this name, and the
    /// folder has no such file. Only [`Table::open`](crate::Table::open)
    /// returns this. Nothing in the folder was changed.
    MissingColumnFile(String),
    /// [`Options::bucket_rows`](crate::Options::bucket_rows) is 0. Nothing
    /// was read or changed.
    ZeroBucketRows,
    /// [`Options::max_open_buckets`](crate::Options::max_open_buckets) is
    /// 0. Nothing was read or changed.
    ZeroMaxOpenBuckets,
    /// [`Options::max_log_bytes`](crate::Options::max_log_bytes) is 0.
    /// Nothing was read or changed.
    ZeroMaxLogBytes,
    /// The log of the table, the file `log`, is not a log this table can
    /// use: its marker is wrong, it has a version this code does not
    /// know, or it holds keys of another key type than `u64`. Only
    /// [`Table::open`](crate::Table::open) returns this. Nothing in the
    /// folder was changed.
    Log(LogError),
    /// A put record of the table's log is not a row of the table's
    /// description. Only [`Table::open`](crate::Table::open) returns
    /// this. Nothing in the folder was changed.
    LogRecord {
        /// The row number of the record.
        row: u64,
        /// Why the record is not a row of the table.
        error: LogRecordError,
    },
    /// An earlier insert or delete could not force the log to disk, with
    /// [`Options::sync_writes`](crate::Options::sync_writes), so the log
    /// on disk may have a hole and the table takes no more rows and no
    /// more deletes. Nothing was written and the table is unchanged. Open
    /// the table again to insert or delete again.
    LogNotForced,
    /// The row given to [`Table::insert`](crate::Table::insert) is
    /// refused. The table is unchanged.
    Row(RowError),
    /// A row of the list given to
    /// [`Table::insert_rows`](crate::Table::insert_rows) is refused. No
    /// row of the list was inserted: the table is unchanged.
    RowOfList {
        /// Which row of the list it is: 1 is the first.
        row: usize,
        /// What is wrong with the row.
        error: RowError,
    },
    /// The table has no projection with this name.
    UnknownProjection(String),
    /// A column file of the table cannot be read.
    ColumnFile(ColumnFileError),
    /// The query given to [`Table::select`](crate::Table::select), to
    /// [`Table::delete`](crate::Table::delete) or to
    /// [`Table::aggregate`](crate::Table::aggregate) is refused. No file
    /// was read, and no row was deleted.
    Query(QueryError),
    /// The list of what to compute that was given to
    /// [`Table::aggregate`](crate::Table::aggregate) is refused. No file
    /// was read.
    Aggregate(AggregateError),
    /// The sum of the `int` column with this name, over the rows of a
    /// query, does not fit an `i64`. Only
    /// [`Table::aggregate`](crate::Table::aggregate) returns this.
    SumTooLarge(String),
}

/// What is wrong with a list of what to compute that a table refuses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AggregateError {
    /// The list is empty.
    Empty,
    /// The table has no column with this name.
    UnknownColumn(String),
    /// The column is in another projection than the one the query is on.
    OtherProjection {
        /// The name of the column.
        column: String,
        /// The name of the projection the column is in.
        projection: String,
        /// The name of the projection the query is on.
        queried: String,
    },
    /// A sum or an average is asked of a `text` column.
    Text {
        /// What is asked: `sum` or `avg`.
        aggregate: &'static str,
        /// The name of the column.
        column: String,
    },
}

impl fmt::Display for AggregateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AggregateError::Empty => write!(f, "the list of what to compute is empty"),
            AggregateError::UnknownColumn(column) => write!(
                f,
                "it names the column {column:?}, and the table has no such column"
            ),
            AggregateError::OtherProjection {
                column,
                projection,
                queried,
            } => write!(
                f,
                "it names the column {column:?}, which is in the projection {projection:?}, \
                 and the query is on the projection {queried:?}"
            ),
            AggregateError::Text { aggregate, column } => write!(
                f,
                "the column {column:?} is of the type text, which has no {aggregate}"
            ),
        }
    }
}

impl std::error::Error for AggregateError {}

/// The low or the high end of the range of a query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeEnd {
    /// The low end.
    Low,
    /// The high end.
    High,
}

impl RangeEnd {
    /// The name of the end: `low` or `high`.
    pub fn name(self) -> &'static str {
        match self {
            RangeEnd::Low => "low",
            RangeEnd::High => "high",
        }
    }
}

/// What is wrong with a query that a table refuses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryError {
    /// The table has no column with this name: the first column of the
    /// query, or a named column of the answer.
    UnknownColumn(String),
    /// The first column of the query is not the indexed column of a
    /// projection.
    NotIndexed {
        /// The name of the column.
        column: String,
        /// The name of the projection the column is in.
        projection: String,
        /// The name of the indexed column of that projection.
        indexed: String,
    },
    /// A named column of the answer is in another projection than the one
    /// the query is on.
    OtherProjection {
        /// The name of the column.
        column: String,
        /// The name of the projection the column is in.
        projection: String,
        /// The name of the projection the query is on.
        queried: String,
    },
    /// The value of an end of the range has another type than the indexed
    /// column.
    WrongEndType {
        /// Which end it is.
        end: RangeEnd,
        /// The name of the indexed column.
        column: String,
        /// The type of the indexed column.
        column_type: ColumnType,
        /// The type of the value of the end.
        value_type: ColumnType,
    },
    /// The value of an end of the range is `Missing`.
    MissingEnd {
        /// Which end it is.
        end: RangeEnd,
    },
    /// The value of an end of the range is "not a number".
    NotANumberEnd {
        /// Which end it is.
        end: RangeEnd,
    },
    /// The table has no column with this name, which a condition names.
    UnknownConditionColumn(String),
    /// The column of a condition is in another projection than the one
    /// the query is on.
    ConditionOtherProjection {
        /// The name of the column.
        column: String,
        /// The name of the projection the column is in.
        projection: String,
        /// The name of the projection the query is on.
        queried: String,
    },
    /// The value of a condition has another type than its column.
    WrongConditionType {
        /// The name of the column.
        column: String,
        /// The type of the column.
        column_type: ColumnType,
        /// The type of the value of the condition.
        value_type: ColumnType,
    },
    /// The value of a condition is `Missing`.
    MissingCondition {
        /// The name of the column.
        column: String,
    },
    /// The value of a condition is "not a number".
    NotANumberCondition {
        /// The name of the column.
        column: String,
    },
}

impl fmt::Display for QueryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            QueryError::UnknownColumn(column) => {
                write!(f, "the table has no column {column:?}")
            }
            QueryError::NotIndexed {
                column,
                projection,
                indexed,
            } => write!(
                f,
                "the column {column:?} is not the indexed column of a projection: \
                 it is in the projection {projection:?}, whose indexed column is {indexed:?}"
            ),
            QueryError::OtherProjection {
                column,
                projection,
                queried,
            } => write!(
                f,
                "the column {column:?} is in the projection {projection:?}, \
                 and the query is on the projection {queried:?}"
            ),
            QueryError::WrongEndType {
                end,
                column,
                column_type,
                value_type,
            } => write!(
                f,
                "the indexed column {column:?} is of the type {}, \
                 and the {} end of the range is of the type {}",
                column_type.name(),
                end.name(),
                value_type.name()
            ),
            QueryError::MissingEnd { end } => {
                write!(f, "the {} end of the range is a missing value", end.name())
            }
            QueryError::NotANumberEnd { end } => {
                write!(f, "the {} end of the range is \"not a number\"", end.name())
            }
            QueryError::UnknownConditionColumn(column) => write!(
                f,
                "a condition names the column {column:?}, and the table has no such column"
            ),
            QueryError::ConditionOtherProjection {
                column,
                projection,
                queried,
            } => write!(
                f,
                "a condition names the column {column:?}, which is in the projection \
                 {projection:?}, and the query is on the projection {queried:?}"
            ),
            QueryError::WrongConditionType {
                column,
                column_type,
                value_type,
            } => write!(
                f,
                "the column {column:?} is of the type {}, \
                 and the value of its condition is of the type {}",
                column_type.name(),
                value_type.name()
            ),
            QueryError::MissingCondition { column } => write!(
                f,
                "the value of the condition on the column {column:?} is a missing value"
            ),
            QueryError::NotANumberCondition { column } => write!(
                f,
                "the value of the condition on the column {column:?} is \"not a number\""
            ),
        }
    }
}

impl std::error::Error for QueryError {}

/// What is wrong with a row that a table refuses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowError {
    /// The row has another number of values than the table has columns.
    WrongCount {
        /// The number of values of the row.
        values: usize,
        /// The number of columns of the table.
        columns: usize,
    },
    /// A value has another type than its column.
    WrongType {
        /// The name of the column.
        column: String,
        /// The type of the column.
        column_type: ColumnType,
        /// The type of the value.
        value_type: ColumnType,
    },
    /// The value of an indexed column is missing.
    MissingIndexed {
        /// The name of the column.
        column: String,
    },
    /// A floating-point value is "not a number".
    NotANumber {
        /// The name of the column.
        column: String,
    },
}

impl fmt::Display for RowError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RowError::WrongCount { values, columns } => write!(
                f,
                "the row has {values} values, and the table has {columns} columns"
            ),
            RowError::WrongType {
                column,
                column_type,
                value_type,
            } => write!(
                f,
                "the column {column:?} is of the type {}, and its value is of the type {}",
                column_type.name(),
                value_type.name()
            ),
            RowError::MissingIndexed { column } => write!(
                f,
                "the column {column:?} is indexed, and its value is missing"
            ),
            RowError::NotANumber { column } => {
                write!(f, "the value of the column {column:?} is \"not a number\"")
            }
        }
    }
}

impl std::error::Error for RowError {}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(error) => write!(f, "the table's folder: {error}"),
            Error::InUse => write!(
                f,
                "the table is in use: a table is already open on this folder, \
                 in this program or in another"
            ),
            Error::NoTable => write!(f, "there is no table in the folder"),
            Error::TableExists => write!(f, "the folder already holds a table"),
            Error::FolderNotEmpty => write!(
                f,
                "the folder is not empty: a table is made in an empty folder or a new one"
            ),
            Error::DescriptionFile(error) => {
                write!(f, "the description file of the table: {error}")
            }
            Error::TableList(error) => write!(f, "the table's list: {error}"),
            Error::DeletedRows(error) => {
                write!(f, "the file of the deleted rows: {error}")
            }
            Error::MissingColumnFile(name) => write!(
                f,
                "the table's list names the column file {name}, which is not in the folder"
            ),
            Error::ZeroBucketRows => {
                write!(f, "the number of rows of a bucket must be at least 1")
            }
            Error::ZeroMaxOpenBuckets => {
                write!(f, "the highest number of open buckets must be at least 1")
            }
            Error::ZeroMaxLogBytes => write!(
                f,
                "the size of the log before a save point must be at least 1 byte"
            ),
            Error::Log(error) => write!(f, "the log of the table: {error}"),
            Error::LogRecord { row, error } => write!(
                f,
                "the log of the table: the record of row {row} is not a row of the table: {error}"
            ),
            Error::LogNotForced => write!(
                f,
                "an earlier insert or delete could not force the log to disk: \
                 open the table again before the next insert or delete"
            ),
            Error::Row(error) => write!(f, "the row is refused: {error}"),
            Error::RowOfList { row, error } => {
                write!(f, "row {row} of the list is refused: {error}")
            }
            Error::UnknownProjection(name) => {
                write!(f, "the table has no projection {name:?}")
            }
            Error::ColumnFile(error) => write!(f, "a column file of the table: {error}"),
            Error::Query(error) => write!(f, "the query is refused: {error}"),
            Error::Aggregate(error) => {
                write!(f, "what to compute is refused: {error}")
            }
            Error::SumTooLarge(column) => write!(
                f,
                "the sum of the column {column:?} does not fit a whole number of 64 bits"
            ),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(error) => Some(error),
            Error::DescriptionFile(error) => Some(error),
            Error::TableList(error) => Some(error),
            Error::DeletedRows(error) => Some(error),
            Error::Log(error) => Some(error),
            Error::LogRecord { error, .. } => Some(error),
            Error::Row(error) | Error::RowOfList { error, .. } => Some(error),
            Error::ColumnFile(error) => Some(error),
            Error::Query(error) => Some(error),
            Error::Aggregate(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Error {
        Error::Io(error)
    }
}

impl From<DescriptionFileError> for Error {
    fn from(error: DescriptionFileError) -> Error {
        Error::DescriptionFile(error)
    }
}

impl From<TableListError> for Error {
    fn from(error: TableListError) -> Error {
        Error::TableList(error)
    }
}

impl From<DeletedRowsError> for Error {
    fn from(error: DeletedRowsError) -> Error {
        Error::DeletedRows(error)
    }
}

impl From<LogError> for Error {
    /// A log that cannot be read at all is [`Error::Io`], and one that
    /// cannot be used is [`Error::Log`].
    fn from(error: LogError) -> Error {
        match error {
            LogError::Io(error) => Error::Io(error),
            error => Error::Log(error),
        }
    }
}

impl From<ColumnFileError> for Error {
    fn from(error: ColumnFileError) -> Error {
        Error::ColumnFile(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DescriptionError;

    #[test]
    fn every_kind_has_a_message_of_one_line() {
        let errors = [
            Error::Io(io::Error::other("no disk")),
            Error::InUse,
            Error::NoTable,
            Error::TableExists,
            Error::FolderNotEmpty,
            Error::DescriptionFile(DescriptionFileError::BadMarker),
            Error::DescriptionFile(DescriptionFileError::UnknownVersion(7)),
            Error::DescriptionFile(DescriptionFileError::ChecksumMismatch),
            Error::DescriptionFile(DescriptionFileError::Truncated),
            Error::DescriptionFile(DescriptionFileError::UnknownColumnType(9)),
            Error::DescriptionFile(DescriptionFileError::NotUtf8),
            Error::DescriptionFile(DescriptionFileError::BadDescription(
                DescriptionError::BadName("a\nb".to_string()),
            )),
            Error::TableList(TableListError::BadMarker),
            Error::TableList(TableListError::UnknownVersion(7)),
            Error::TableList(TableListError::ChecksumMismatch),
            Error::TableList(TableListError::Truncated),
            Error::TableList(TableListError::BadKey(pli_engine::KeyError::NotUtf8)),
            Error::TableList(TableListError::ProjectionCount {
                list: 2,
                description: 3,
            }),
            Error::TableList(TableListError::ZeroNextRow),
            Error::TableList(TableListError::ZeroNextFile),
            Error::TableList(TableListError::BadFileNumber { file: 9, next: 4 }),
            Error::TableList(TableListError::FileNamedTwice(2)),
            Error::TableList(TableListError::LowAboveHigh { file: 2 }),
            Error::TableList(TableListError::StartsNotAscending {
                projection: "by_id".to_string(),
            }),
            Error::DeletedRows(DeletedRowsError::BadMarker),
            Error::DeletedRows(DeletedRowsError::UnknownVersion(7)),
            Error::DeletedRows(DeletedRowsError::ChecksumMismatch),
            Error::DeletedRows(DeletedRowsError::Truncated),
            Error::DeletedRows(DeletedRowsError::NotAscending { row: 4 }),
            Error::MissingColumnFile("columns-000003".to_string()),
            Error::ZeroBucketRows,
            Error::ZeroMaxOpenBuckets,
            Error::ZeroMaxLogBytes,
            Error::Log(LogError::BadMarker),
            Error::Log(LogError::UnknownVersion(7)),
            Error::Log(LogError::WrongKeyType {
                file: pli_engine::KeyType::Text,
                expected: pli_engine::KeyType::U64,
            }),
            Error::LogRecord {
                row: 12,
                error: LogRecordError::Truncated,
            },
            Error::LogNotForced,
            Error::Row(RowError::WrongCount {
                values: 1,
                columns: 2,
            }),
            Error::Row(RowError::WrongType {
                column: "id".to_string(),
                column_type: ColumnType::Int,
                value_type: ColumnType::Text,
            }),
            Error::Row(RowError::MissingIndexed {
                column: "id".to_string(),
            }),
            Error::Row(RowError::NotANumber {
                column: "price".to_string(),
            }),
            Error::RowOfList {
                row: 3,
                error: RowError::NotANumber {
                    column: "price".to_string(),
                },
            },
            Error::UnknownProjection("by_id".to_string()),
            Error::ColumnFile(ColumnFileError::BadMarker),
            Error::Query(QueryError::UnknownColumn("size".to_string())),
            Error::Query(QueryError::NotIndexed {
                column: "name".to_string(),
                projection: "by_id".to_string(),
                indexed: "id".to_string(),
            }),
            Error::Query(QueryError::OtherProjection {
                column: "price".to_string(),
                projection: "by_price".to_string(),
                queried: "by_id".to_string(),
            }),
            Error::Query(QueryError::WrongEndType {
                end: RangeEnd::Low,
                column: "id".to_string(),
                column_type: ColumnType::Int,
                value_type: ColumnType::Text,
            }),
            Error::Query(QueryError::MissingEnd { end: RangeEnd::Low }),
            Error::Query(QueryError::MissingEnd {
                end: RangeEnd::High,
            }),
            Error::Query(QueryError::NotANumberEnd { end: RangeEnd::Low }),
            Error::Query(QueryError::NotANumberEnd {
                end: RangeEnd::High,
            }),
            Error::Query(QueryError::UnknownConditionColumn("size".to_string())),
            Error::Query(QueryError::ConditionOtherProjection {
                column: "price".to_string(),
                projection: "by_price".to_string(),
                queried: "by_id".to_string(),
            }),
            Error::Query(QueryError::WrongConditionType {
                column: "id".to_string(),
                column_type: ColumnType::Int,
                value_type: ColumnType::Text,
            }),
            Error::Query(QueryError::MissingCondition {
                column: "id".to_string(),
            }),
            Error::Query(QueryError::NotANumberCondition {
                column: "price".to_string(),
            }),
            Error::Aggregate(AggregateError::Empty),
            Error::Aggregate(AggregateError::UnknownColumn("size".to_string())),
            Error::Aggregate(AggregateError::OtherProjection {
                column: "price".to_string(),
                projection: "by_price".to_string(),
                queried: "by_id".to_string(),
            }),
            Error::Aggregate(AggregateError::Text {
                aggregate: "sum",
                column: "name".to_string(),
            }),
            Error::Aggregate(AggregateError::Text {
                aggregate: "avg",
                column: "name".to_string(),
            }),
            Error::SumTooLarge("count".to_string()),
        ];
        let mut messages = Vec::new();
        for error in &errors {
            let message = error.to_string();
            assert!(!message.is_empty(), "{error:?}");
            assert!(!message.contains('\n'), "{error:?}");
            messages.push(message);
        }
        // Each kind has a message of its own.
        for (at, message) in messages.iter().enumerate() {
            assert!(!messages[..at].contains(message), "{message}");
        }
    }

    #[test]
    fn the_messages_say_what_went_wrong() {
        assert_eq!(
            Error::Io(io::Error::other("no disk")).to_string(),
            "the table's folder: no disk"
        );
        assert_eq!(
            Error::InUse.to_string(),
            "the table is in use: a table is already open on this folder, \
             in this program or in another"
        );
        assert_eq!(
            Error::NoTable.to_string(),
            "there is no table in the folder"
        );
        assert_eq!(
            Error::TableExists.to_string(),
            "the folder already holds a table"
        );
        assert_eq!(
            Error::FolderNotEmpty.to_string(),
            "the folder is not empty: a table is made in an empty folder or a new one"
        );
        assert_eq!(
            Error::DescriptionFile(DescriptionFileError::BadMarker).to_string(),
            "the description file of the table: the file does not start with the marker PLITABLE"
        );
        assert_eq!(
            Error::TableList(TableListError::BadMarker).to_string(),
            "the table's list: the file does not start with the marker PLITLIST"
        );
        assert_eq!(
            Error::MissingColumnFile("columns-000003".to_string()).to_string(),
            "the table's list names the column file columns-000003, which is not in the folder"
        );
        assert_eq!(
            Error::ZeroBucketRows.to_string(),
            "the number of rows of a bucket must be at least 1"
        );
        assert_eq!(
            Error::ZeroMaxOpenBuckets.to_string(),
            "the highest number of open buckets must be at least 1"
        );
        assert_eq!(
            Error::UnknownProjection("by_id".to_string()).to_string(),
            "the table has no projection \"by_id\""
        );
    }

    #[test]
    fn the_messages_of_the_log_say_what_went_wrong_and_name_the_row() {
        assert_eq!(
            Error::ZeroMaxLogBytes.to_string(),
            "the size of the log before a save point must be at least 1 byte"
        );
        assert!(Error::Log(LogError::BadMarker)
            .to_string()
            .starts_with("the log of the table: "));
        assert_eq!(
            Error::LogRecord {
                row: 12,
                error: LogRecordError::TooLong,
            }
            .to_string(),
            "the log of the table: the record of row 12 is not a row of the table: \
             there are bytes after the value of the last column"
        );
        assert_eq!(
            Error::LogNotForced.to_string(),
            "an earlier insert or delete could not force the log to disk: \
             open the table again before the next insert or delete"
        );
        assert_eq!(
            Error::DeletedRows(DeletedRowsError::NotAscending { row: 4 }).to_string(),
            "the file of the deleted rows: the row numbers of the file are not in \
             ascending order: 4 is not above the number before it"
        );
    }

    #[test]
    fn a_log_that_cannot_be_read_is_an_io_error_and_one_that_cannot_be_used_its_own() {
        let error = Error::from(LogError::Io(io::Error::other("no access")));
        assert!(matches!(error, Error::Io(_)));
        let error = Error::from(LogError::UnknownVersion(7));
        assert!(matches!(error, Error::Log(LogError::UnknownVersion(7))));
    }

    #[test]
    fn the_message_of_a_refused_row_names_the_column_and_what_is_wrong() {
        assert_eq!(
            Error::Row(RowError::WrongCount {
                values: 1,
                columns: 2,
            })
            .to_string(),
            "the row is refused: the row has 1 values, and the table has 2 columns"
        );
        assert_eq!(
            Error::Row(RowError::WrongType {
                column: "id".to_string(),
                column_type: ColumnType::Int,
                value_type: ColumnType::Text,
            })
            .to_string(),
            "the row is refused: the column \"id\" is of the type int, \
             and its value is of the type text"
        );
        assert_eq!(
            Error::Row(RowError::MissingIndexed {
                column: "id".to_string(),
            })
            .to_string(),
            "the row is refused: the column \"id\" is indexed, and its value is missing"
        );
        assert_eq!(
            Error::RowOfList {
                row: 3,
                error: RowError::NotANumber {
                    column: "price".to_string(),
                },
            }
            .to_string(),
            "row 3 of the list is refused: \
             the value of the column \"price\" is \"not a number\""
        );
    }

    #[test]
    fn the_message_of_a_refused_query_says_what_is_wrong() {
        assert_eq!(
            Error::Query(QueryError::UnknownColumn("size".to_string())).to_string(),
            "the query is refused: the table has no column \"size\""
        );
        assert_eq!(
            Error::Query(QueryError::NotIndexed {
                column: "name".to_string(),
                projection: "by_id".to_string(),
                indexed: "id".to_string(),
            })
            .to_string(),
            "the query is refused: the column \"name\" is not the indexed column of a \
             projection: it is in the projection \"by_id\", whose indexed column is \"id\""
        );
        assert_eq!(
            Error::Query(QueryError::OtherProjection {
                column: "price".to_string(),
                projection: "by_price".to_string(),
                queried: "by_id".to_string(),
            })
            .to_string(),
            "the query is refused: the column \"price\" is in the projection \"by_price\", \
             and the query is on the projection \"by_id\""
        );
        assert_eq!(
            Error::Query(QueryError::WrongEndType {
                end: RangeEnd::High,
                column: "id".to_string(),
                column_type: ColumnType::Int,
                value_type: ColumnType::Text,
            })
            .to_string(),
            "the query is refused: the indexed column \"id\" is of the type int, \
             and the high end of the range is of the type text"
        );
        assert_eq!(
            Error::Query(QueryError::MissingEnd { end: RangeEnd::Low }).to_string(),
            "the query is refused: the low end of the range is a missing value"
        );
        assert_eq!(
            Error::Query(QueryError::NotANumberEnd {
                end: RangeEnd::High
            })
            .to_string(),
            "the query is refused: the high end of the range is \"not a number\""
        );
    }

    #[test]
    fn the_message_of_a_refused_list_of_what_to_compute_says_what_is_wrong() {
        assert_eq!(
            Error::Aggregate(AggregateError::Empty).to_string(),
            "what to compute is refused: the list of what to compute is empty"
        );
        assert_eq!(
            Error::Aggregate(AggregateError::UnknownColumn("size".to_string())).to_string(),
            "what to compute is refused: it names the column \"size\", \
             and the table has no such column"
        );
        assert_eq!(
            Error::Aggregate(AggregateError::OtherProjection {
                column: "price".to_string(),
                projection: "by_price".to_string(),
                queried: "by_id".to_string(),
            })
            .to_string(),
            "what to compute is refused: it names the column \"price\", which is in the \
             projection \"by_price\", and the query is on the projection \"by_id\""
        );
        assert_eq!(
            Error::Aggregate(AggregateError::Text {
                aggregate: "avg",
                column: "name".to_string(),
            })
            .to_string(),
            "what to compute is refused: the column \"name\" is of the type text, \
             which has no avg"
        );
        assert_eq!(
            Error::SumTooLarge("count".to_string()).to_string(),
            "the sum of the column \"count\" does not fit a whole number of 64 bits"
        );
        let error = Error::Aggregate(AggregateError::Empty);
        assert!(std::error::Error::source(&error).is_some());
    }
}
