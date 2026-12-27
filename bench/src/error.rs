//! What can go wrong in a run.

use std::fmt;
use std::io;

/// The error of [`run`](crate::run).
#[derive(Debug)]
pub enum Error {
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
            Error::FolderNotEmpty => None,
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
    fn the_folder_error_says_what_a_run_needs() {
        let error = Error::FolderNotEmpty;
        assert!(error.to_string().contains("needs a new folder"));
        assert!(error.source().is_none());
    }
}
