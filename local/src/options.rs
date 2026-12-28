//! The settings of a store.

/// The settings a store is opened with. `Options::default()` gives the
/// defaults.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Options {
    /// The number of entries a bucket holds. A bucket that holds this many is
    /// written to disk. It must be at least 1. The default is 1000.
    pub bucket_capacity: usize,
    /// The highest number of open buckets the store splits its key space
    /// into. Each open bucket owns a part of the key space, and the range of
    /// a full bucket is split in two while the store has fewer open buckets
    /// than this. It must be at least 1. With 1 the store has one open
    /// bucket that owns every key. The default is 16.
    pub max_open_buckets: usize,
    /// The size of the log file, in bytes, past which the store makes a save
    /// point by itself: it writes its open buckets and the list of its state,
    /// and starts the log again, empty. A put or a delete that leaves the log
    /// larger than this makes the save point before it returns. It must be at
    /// least 1. The default is 64 MiB.
    pub max_log_bytes: u64,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            bucket_capacity: 1000,
            max_open_buckets: 16,
            max_log_bytes: 64 * 1024 * 1024,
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

    #[test]
    fn the_default_number_of_open_buckets_is_16() {
        assert_eq!(Options::default().max_open_buckets, 16);
    }

    #[test]
    fn the_default_size_of_the_log_before_a_save_point_is_64_mib() {
        assert_eq!(Options::default().max_log_bytes, 67_108_864);
    }
}
