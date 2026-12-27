//! What can go wrong in the store.

use std::fmt;
use std::io;

/// The error of every `Store` function.
#[derive(Debug)]
pub enum Error {
    /// Reading or writing the store's folder failed.
    Io(io::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(error) => write!(f, "the store's folder: {error}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(error) => Some(error),
        }
    }
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Error {
        Error::Io(error)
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
}
