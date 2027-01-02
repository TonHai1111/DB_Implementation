//! What can go wrong with a table.

use std::fmt;
use std::io;

use pli_engine::{ColumnFileError, ColumnType};

use crate::{DescriptionFileError, TableListError};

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
    /// The query given to [`Table::select`](crate::Table::select) is
    /// refused. No file was read.
    Query(QueryError),
}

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
            Error::Row(error) => write!(f, "the row is refused: {error}"),
            Error::RowOfList { row, error } => {
                write!(f, "row {row} of the list is refused: {error}")
            }
            Error::UnknownProjection(name) => {
                write!(f, "the table has no projection {name:?}")
            }
            Error::ColumnFile(error) => write!(f, "a column file of the table: {error}"),
            Error::Query(error) => write!(f, "the query is refused: {error}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(error) => Some(error),
            Error::DescriptionFile(error) => Some(error),
            Error::TableList(error) => Some(error),
            Error::Row(error) | Error::RowOfList { error, .. } => Some(error),
            Error::ColumnFile(error) => Some(error),
            Error::Query(error) => Some(error),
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
            Error::MissingColumnFile("columns-000003".to_string()),
            Error::ZeroBucketRows,
            Error::ZeroMaxOpenBuckets,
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
}
