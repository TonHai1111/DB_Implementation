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
    /// Whether a put or a delete forces the log to disk before it returns.
    /// The default is `false`.
    ///
    /// With `false` a write is confirmed when its log record has been handed
    /// to the operating system. With `true` it is confirmed only when the
    /// log has been forced to disk with the record in it.
    ///
    /// What a confirmed write survives:
    ///
    /// | `sync_writes` | a crash of the program | a power cut |
    /// |---|---|---|
    /// | `false` (the default) | every confirmed write survives | the writes up to the last save point survive; the writes after it can be lost |
    /// | `true` | every confirmed write survives | every confirmed write survives |
    ///
    /// A crash of the operating system counts as a power cut. A save point
    /// is a [`Store::close`](crate::Store::close), or the one the store
    /// makes by itself when the log has grown past `max_log_bytes`.
    ///
    /// `true` is slower, often by far. Without it a write ends when the
    /// operating system has the record in its memory, and the system writes
    /// it to the disk later, many records at once. With it every put and
    /// every delete waits until the disk itself says that the record is
    /// stored, and a disk takes far longer for that than memory takes for a
    /// copy: about a millisecond or more for each write on many disks.
    ///
    /// For the promise of `true`, the store does three more things. When it
    /// is opened it forces its folder to disk, which makes the name of the
    /// log file last, and the folder above it when it created its folder;
    /// on Windows a folder cannot be forced to disk, and this is left out.
    /// When it is opened on a log that holds records, it makes a save point
    /// before it takes a write: the records of the store before may never
    /// have reached the disk, and a new record behind them would be lost
    /// with them. And when a forcing fails, the put or the delete returns
    /// the error, and every later one returns
    /// [`Error::LogNotForced`](crate::Error::LogNotForced), until the store
    /// is closed or opened again.
    ///
    /// [`Counts::log_forced_to_disk`](crate::Counts::log_forced_to_disk)
    /// counts the times the log was forced to disk for a write.
    pub sync_writes: bool,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            bucket_capacity: 1000,
            max_open_buckets: 16,
            max_log_bytes: 64 * 1024 * 1024,
            sync_writes: false,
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

    #[test]
    fn writes_are_not_forced_to_disk_by_default() {
        assert!(!Options::default().sync_writes);
    }
}
