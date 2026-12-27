//! The settings of a store.

/// The settings a store is opened with. `Options::default()` gives the
/// defaults.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Options {
    /// The number of entries a bucket holds. A bucket that holds this many is
    /// written to disk. It must be at least 1. The default is 1000.
    pub bucket_capacity: usize,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            bucket_capacity: 1000,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_bucket_capacity_is_1000() {
        assert_eq!(Options::default().bucket_capacity, 1000);
    }
}
