//! What can go wrong with a table.

use std::fmt;
use std::io;

use crate::DescriptionFileError;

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
}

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
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(error) => Some(error),
            Error::DescriptionFile(error) => Some(error),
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
    }
}
