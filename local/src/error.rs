//! What can go wrong in the store.

use std::fmt;
use std::io;

use pli_engine::BucketFileError;

use crate::StoreListError;

/// The error of every `Store` function.
#[derive(Debug)]
pub enum Error {
    /// Reading or writing the store's folder failed.
    Io(io::Error),
    /// A bucket file of the store could not be read back.
    BucketFile(BucketFileError),
    /// The folder holds bucket files but no list of the store's state: the
    /// store was not closed, so it cannot be opened again.
    MissingList,
    /// The list of the store's state could not be read back.
    StoreList(StoreListError),
    /// The list of the store's state names a bucket file that is not in the
    /// folder. This is the name of that file.
    MissingBucketFile(String),
    /// The options ask for buckets that hold no entry.
    ZeroBucketCapacity,
    /// The options ask for a store with no open bucket.
    ZeroMaxOpenBuckets,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(error) => write!(f, "the store's folder: {error}"),
            Error::BucketFile(error) => write!(f, "a bucket file of the store: {error}"),
            Error::MissingList => write!(
                f,
                "the folder holds bucket files but no list of them: the store was not closed"
            ),
            Error::StoreList(error) => write!(f, "the list of the store's state: {error}"),
            Error::MissingBucketFile(name) => write!(
                f,
                "the list of the store's state names the bucket file {name}, which is missing"
            ),
            Error::ZeroBucketCapacity => write!(f, "the bucket capacity must be at least 1"),
            Error::ZeroMaxOpenBuckets => {
                write!(f, "the number of open buckets must be at least 1")
            }
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(error) => Some(error),
            Error::BucketFile(error) => Some(error),
            Error::StoreList(error) => Some(error),
            Error::MissingList
            | Error::MissingBucketFile(_)
            | Error::ZeroBucketCapacity
            | Error::ZeroMaxOpenBuckets => None,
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
    fn a_store_list_error_keeps_its_cause_and_names_it() {
        let error = Error::from(StoreListError::Truncated);
        assert!(matches!(error, Error::StoreList(_)));
        assert!(error.to_string().contains("the list is cut short"));
        assert!(error.source().is_some());
    }

    #[test]
    fn the_missing_bucket_file_error_names_the_file() {
        let error = Error::MissingBucketFile("bucket-000007".to_string());
        assert!(error.to_string().contains("bucket-000007"));
        assert!(error.source().is_none());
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
