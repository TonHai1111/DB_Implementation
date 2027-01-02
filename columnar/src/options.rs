//! The settings of a table.

/// The settings a table is made or opened with, by
/// [`Table::create_with`](crate::Table::create_with) and
/// [`Table::open_with`](crate::Table::open_with). `Options::default()`
/// gives the defaults.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Options {
    /// The number of rows a bucket of a projection holds. A bucket that
    /// holds this many is written to disk as one column file. It must be
    /// at least 1. The default is 1000.
    pub bucket_rows: usize,
    /// The highest number of open buckets of one projection. Each open
    /// bucket owns a part of the values of the indexed column, and the
    /// range of a full bucket is split in two while the projection has
    /// fewer open buckets than this. It must be at least 1. The default is
    /// 16.
    pub max_open_buckets: usize,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            bucket_rows: 1000,
            max_open_buckets: 16,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_defaults_are_1000_rows_and_16_open_buckets() {
        let options = Options::default();
        assert_eq!(options.bucket_rows, 1000);
        assert_eq!(options.max_open_buckets, 16);
    }
}
