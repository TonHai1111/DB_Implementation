//! What can go wrong in a run.

use std::fmt;
use std::io;

/// The error of [`run`](crate::run).
#[derive(Debug)]
pub enum Error {
    /// The configuration has a wrong value: more deletes than keys, no
    /// writer thread, too many threads, or floating-point keys with keys
    /// too high to be exact. The text says which and why.
    BadConfig(String),
    /// The folder of the run holds files already. A run starts with a new
    /// store, so that its counts are those of its own keys.
    FolderNotEmpty,
    /// Reading the folder failed.
    Io(io::Error),
    /// The store returned an error.
    Store(pli_local::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::BadConfig(reason) => write!(f, "the configuration: {reason}"),
            Error::FolderNotEmpty => {
                write!(f, "the folder is not empty: a run needs a new folder")
            }
            Error::Io(error) => write!(f, "the folder of the run: {error}"),
            Error::Store(error) => write!(f, "the store: {error}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::BadConfig(_) | Error::FolderNotEmpty => None,
            Error::Io(error) => Some(error),
            Error::Store(error) => Some(error),
        }
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Error {
        Error::Io(error)
    }
}

impl From<pli_local::Error> for Error {
    fn from(error: pli_local::Error) -> Error {
        Error::Store(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error as _;

    #[test]
    fn a_store_error_keeps_its_cause_and_names_it() {
        let error = Error::from(pli_local::Error::ZeroBucketCapacity);
        assert!(error.to_string().contains("bucket capacity"));
        assert!(error.source().is_some());
    }

    #[test]
    fn an_io_error_keeps_its_cause_and_names_it() {
        let error = Error::from(io::Error::new(io::ErrorKind::PermissionDenied, "no access"));
        assert!(error.to_string().contains("no access"));
        assert!(error.source().is_some());
    }

    #[test]
    fn a_wrong_configuration_is_named_with_its_reason() {
        let error = Error::BadConfig("--writers must be at least 1".to_string());
        assert!(error.to_string().contains("--writers must be at least 1"));
        assert!(error.source().is_none());
    }

    #[test]
    fn the_folder_error_says_what_a_run_needs() {
        let error = Error::FolderNotEmpty;
        assert!(error.to_string().contains("needs a new folder"));
        assert!(error.source().is_none());
    }
}
