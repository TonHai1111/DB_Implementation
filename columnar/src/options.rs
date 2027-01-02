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
    /// The size of the table's log, the file `log`, in bytes, past which
    /// the table makes a save point by itself: it writes its open buckets
    /// as column files and the table's list, and starts the log again,
    /// empty. An insert or a delete that leaves the log larger than this
    /// makes the save point before it returns. It must be at least 1. The default
    /// is 64 MiB.
    pub max_log_bytes: u64,
    /// Whether an insert forces the log to disk before it returns. The
    /// default is `false`. What is said of an insert and its row here
    /// holds for a delete and its deleted rows too.
    ///
    /// With `false` an insert is confirmed when its record has been handed
    /// to the operating system: every confirmed row survives a crash of
    /// the program, and after a power cut or a crash of the operating
    /// system the rows up to the last save point are there, and rows after
    /// it can be lost. With `true` an insert is confirmed only when the
    /// log has been forced to disk with its record, so a confirmed row
    /// survives a power cut too. That is slower, often by far.
    ///
    /// For the promise of `true`, the table does more. When it is opened
    /// it forces its folder to disk, which makes the name of the log file
    /// last; on Windows a folder cannot be forced to disk, and this is
    /// left out. When it is opened on a log that holds records, it makes
    /// a save point before it takes a row: the records of the table
    /// before may never have reached the disk, and a new record behind
    /// them would be lost with them. When a forcing fails, the
    /// insert returns the error, and every later insert returns
    /// [`Error::LogNotForced`](crate::Error::LogNotForced), until the
    /// table is opened again.
    pub sync_writes: bool,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            bucket_rows: 1000,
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
    fn the_defaults_are_1000_rows_and_16_open_buckets() {
        let options = Options::default();
        assert_eq!(options.bucket_rows, 1000);
        assert_eq!(options.max_open_buckets, 16);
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
