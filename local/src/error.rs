//! What can go wrong in the store.

use std::fmt;
use std::io;

use pli_engine::{BucketFileError, KeyType, LogError};

use crate::StoreListError;

/// The error of every `Store` function.
#[derive(Debug)]
pub enum Error {
    /// Reading or writing the store's folder failed.
    Io(io::Error),
    /// A bucket file of the store could not be read back.
    BucketFile(BucketFileError),
    /// The store is in use: a store is open on the folder, in this program
    /// or in another, and holds the lock on it. Nothing in the folder was
    /// read or changed. The folder can be opened when that store is closed
    /// or dropped, or when its program has ended.
    InUse,
    /// The folder holds no store, or is not there: it has no list of a
    /// store's state, no log and no bucket file. Only
    /// [`Store::open_existing`](crate::Store::open_existing),
    /// [`check`](crate::check) and [`key_type`](crate::key_type) return this; [`Store::open`](crate::Store::open)
    /// makes a new store there. Nothing was created or changed.
    NoStore,
    /// The folder holds bucket files but neither a list of the store's state
    /// nor a log: a store of the format before the log that was not closed,
    /// so it cannot be opened again.
    MissingList,
    /// The folder holds a store of another key type than the one it was
    /// opened with: its list and its log, or the one of the two that is
    /// there, name that key type. A store keeps the key type it was made
    /// with. Nothing in the folder was changed.
    WrongKeyType {
        /// The key type of the store in the folder.
        store: KeyType,
        /// The key type the folder was opened with.
        opened: KeyType,
    },
    /// The log of the store is not a log this store can use: its marker is
    /// wrong, it has a version this code does not know, or it holds keys of
    /// another key type than the list of the store does, or names a key
    /// type this code does not know.
    Log(LogError),
    /// The list of the store's state could not be read back, or is not a
    /// list this store can use: it holds keys of another key type than the
    /// log of the store does, or names a key type this code does not know.
    StoreList(StoreListError),
    /// The list of the store's state names a bucket file that is not in the
    /// folder. This is the name of that file.
    MissingBucketFile(String),
    /// A bucket file the list of the store's state names cannot be used by
    /// this store: it holds keys of another key type than the store, or
    /// names a key type this code does not know.
    UnusableBucketFile {
        /// The name of the file.
        name: String,
        /// Why the file cannot be used.
        error: BucketFileError,
    },
    /// An earlier put or delete could not force the log to disk, with
    /// `Options::sync_writes`, so the log on disk may have a hole and the
    /// store takes no more writes. Nothing was written and the store is
    /// unchanged. Close the store, or open it again, to write again.
    LogNotForced,
    /// The options ask for buckets that hold no entry.
    ZeroBucketCapacity,
    /// The options ask for a store with no open bucket.
    ZeroMaxOpenBuckets,
    /// The options ask for a save point at a log of no bytes.
    ZeroMaxLogBytes,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(error) => write!(f, "the store's folder: {error}"),
            Error::BucketFile(error) => write!(f, "a bucket file of the store: {error}"),
            Error::InUse => write!(
                f,
                "the store is in use: a store is already open on this folder, \
                 in this program or in another"
            ),
            Error::NoStore => write!(f, "there is no store in the folder"),
            Error::MissingList => write!(
                f,
                "the folder holds bucket files but no list of them and no log: \
                 the store was not closed"
            ),
            Error::WrongKeyType { store, opened } => write!(
                f,
                "the store holds keys of the type {}, and it was opened as a store of keys \
                 of the type {}",
                store.name(),
                opened.name()
            ),
            Error::Log(error) => write!(f, "the log of the store: {error}"),
            Error::StoreList(error) => write!(f, "the list of the store's state: {error}"),
            Error::MissingBucketFile(name) => write!(
                f,
                "the list of the store's state names the bucket file {name}, which is missing"
            ),
            Error::UnusableBucketFile { name, error } => {
                write!(f, "the bucket file {name} cannot be used: {error}")
            }
            Error::LogNotForced => write!(
                f,
                "an earlier write could not force the log to disk: \
                 close the store or open it again before the next write"
            ),
            Error::ZeroBucketCapacity => write!(f, "the bucket capacity must be at least 1"),
            Error::ZeroMaxOpenBuckets => {
                write!(f, "the number of open buckets must be at least 1")
            }
            Error::ZeroMaxLogBytes => write!(
                f,
                "the size of the log before a save point must be at least 1 byte"
            ),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(error) => Some(error),
            Error::BucketFile(error) => Some(error),
            Error::StoreList(error) => Some(error),
            Error::Log(error) => Some(error),
            Error::UnusableBucketFile { error, .. } => Some(error),
            Error::InUse
            | Error::NoStore
            | Error::MissingList
            | Error::WrongKeyType { .. }
            | Error::LogNotForced
            | Error::MissingBucketFile(_)
            | Error::ZeroBucketCapacity
            | Error::ZeroMaxOpenBuckets
            | Error::ZeroMaxLogBytes => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Error {
        Error::Io(error)
    }
}

impl From<BucketFileError> for Error {
    fn from(error: BucketFileError) -> Error {
        Error::BucketFile(error)
    }
}

impl From<LogError> for Error {
    /// A log that cannot be read from the folder is an error of the folder.
    /// Only a file that is not a log of a known version and of the key type
    /// of the store is an error of the log.
    fn from(error: LogError) -> Error {
        match error {
            LogError::Io(error) => Error::Io(error),
            error => Error::Log(error),
        }
    }
}

impl From<StoreListError> for Error {
    fn from(error: StoreListError) -> Error {
        Error::StoreList(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error as _;

    #[test]
    fn an_io_error_keeps_its_cause_and_names_it() {
        let error = Error::from(io::Error::new(io::ErrorKind::NotFound, "no such folder"));
        assert!(error.to_string().contains("no such folder"));
        assert!(error.source().is_some());
    }

    #[test]
    fn a_bucket_file_error_keeps_its_cause_and_names_it() {
        let error = Error::from(BucketFileError::Truncated);
        assert!(matches!(error, Error::BucketFile(_)));
        assert!(error.to_string().contains("the bucket file is cut short"));
        assert!(error.source().is_some());
    }

    #[test]
    fn the_missing_list_error_says_that_the_store_was_not_closed() {
        let error = Error::MissingList;
        assert!(error.to_string().contains("the store was not closed"));
        assert!(error.source().is_none());
    }

    #[test]
    fn the_no_store_error_says_that_there_is_no_store() {
        let error = Error::NoStore;
        assert!(error.to_string().contains("there is no store"));
        assert!(error.source().is_none());
    }

    #[test]
    fn the_in_use_error_says_that_the_store_is_in_use() {
        let error = Error::InUse;
        assert!(error.to_string().contains("the store is in use"));
        assert!(error.source().is_none());
    }

    #[test]
    fn the_wrong_key_type_error_is_one_line_that_names_both_key_types() {
        let error = Error::WrongKeyType {
            store: KeyType::Text,
            opened: KeyType::U64,
        };
        assert_eq!(
            error.to_string(),
            "the store holds keys of the type text, and it was opened as a store of keys \
             of the type u64"
        );
        assert_eq!(error.to_string().lines().count(), 1);
        assert!(error.source().is_none());
    }

    #[test]
    fn a_store_list_error_keeps_its_cause_and_names_it() {
        let error = Error::from(StoreListError::Truncated);
        assert!(matches!(error, Error::StoreList(_)));
        assert!(error.to_string().contains("the list is cut short"));
        assert!(error.source().is_some());
    }

    #[test]
    fn a_log_error_keeps_its_cause_and_each_case_has_its_own_message() {
        let marker = Error::from(LogError::BadMarker);
        assert!(matches!(marker, Error::Log(LogError::BadMarker)));
        assert_eq!(
            marker.to_string(),
            "the log of the store: the file is not a log file"
        );
        assert!(marker.source().is_some());
        let version = Error::from(LogError::UnknownVersion(7));
        assert!(matches!(version, Error::Log(LogError::UnknownVersion(7))));
        assert_eq!(
            version.to_string(),
            "the log of the store: the log file has the unknown version 7"
        );
        assert_ne!(Error::MissingList.to_string(), marker.to_string());
    }

    #[test]
    fn a_log_that_cannot_be_read_is_an_error_of_the_folder() {
        let error = Error::from(LogError::Io(io::Error::other("no access")));
        assert!(matches!(error, Error::Io(_)));
        assert!(error.to_string().contains("no access"));
    }

    #[test]
    fn the_log_not_forced_error_says_what_to_do() {
        let error = Error::LogNotForced;
        assert_eq!(
            error.to_string(),
            "an earlier write could not force the log to disk: \
             close the store or open it again before the next write"
        );
        assert!(error.source().is_none());
    }

    #[test]
    fn the_log_size_error_says_what_is_wrong() {
        assert_eq!(
            Error::ZeroMaxLogBytes.to_string(),
            "the size of the log before a save point must be at least 1 byte"
        );
    }

    #[test]
    fn the_missing_bucket_file_error_names_the_file() {
        let error = Error::MissingBucketFile("bucket-000007".to_string());
        assert!(error.to_string().contains("bucket-000007"));
        assert!(error.source().is_none());
    }

    #[test]
    fn the_unusable_bucket_file_error_names_the_file_and_keeps_its_cause() {
        let error = Error::UnusableBucketFile {
            name: "bucket-000007".to_string(),
            error: BucketFileError::UnknownKeyType(9),
        };
        assert_eq!(
            error.to_string(),
            "the bucket file bucket-000007 cannot be used: \
             the bucket file has the unknown key type 9"
        );
        assert!(error.source().is_some());
    }

    #[test]
    fn the_capacity_error_says_what_is_wrong() {
        assert_eq!(
            Error::ZeroBucketCapacity.to_string(),
            "the bucket capacity must be at least 1"
        );
    }

    #[test]
    fn the_open_buckets_error_says_what_is_wrong() {
        let error = Error::ZeroMaxOpenBuckets;
        assert_eq!(
            error.to_string(),
            "the number of open buckets must be at least 1"
        );
        assert!(error.source().is_none());
    }
}
