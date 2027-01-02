//! What one run of the performance program found.

use std::fmt;
use std::time::Duration;

use crate::Config;

/// The report of one run: exact counts and timings.
///
/// The counts are the same on every machine and for every run of the same
/// configuration, so a test can check them. The timings are not: they are
/// reported and never a reason to fail.
///
/// With more than one writer thread the order the keys reach the store in
/// depends on timing, and so do the counts that follow from that order:
/// the two counts of the log, and the bucket files, the bytes on disk and
/// the files read. The table marks them. The other counts stay exact.
#[derive(Debug, Clone, PartialEq)]
pub struct Report {
    /// The configuration of the run.
    pub config: Config,

    /// Count: the keys that were put: the keys of the configuration, and
    /// with reader threads as many again, put beside the lookups.
    pub keys_put: u64,
    /// Count: the keys that were deleted after the puts.
    pub keys_deleted: u64,
    /// Count: the lookups that found their key, with the value put for it.
    pub lookups_found: u64,
    /// Count: the lookups that did not find their key: it was deleted.
    pub lookups_not_found: u64,
    /// Count: the entries returned by all scans together.
    pub scan_entries: u64,
    /// Count: the bucket files in the folder after the run.
    pub bucket_files: u64,
    /// Count: the bytes of all files in the folder after the run: the bucket
    /// files, the store list and the log, which is empty after the close.
    /// The keys are in the bucket files and in the store list, so this
    /// count depends on the key type: it is the same for `u64`, `i64` and
    /// `float`, whose keys are 8 bytes each, and larger for `text`.
    pub bytes_on_disk: u64,
    /// Count: the bucket files one lookup read, on average: the files all
    /// lookups read, as the store counted them, divided by the lookups.
    pub files_read_per_lookup: f64,
    /// Count: the bucket files one scan read, on average: the files all
    /// scans read, as the store counted them, divided by the scans.
    pub files_read_per_scan: f64,
    /// Count: the times the store wrote to its log for a put or a delete,
    /// as the store counted them, before and after the reopen together.
    /// With one writer thread it is the number of puts and deletes. With
    /// more it is at most that, and depends on timing: writes that wait
    /// together go into the log as one write.
    pub log_written_to: u64,
    /// Count: the times the store forced its log to disk for a put or a
    /// delete, as the store counted them, before and after the reopen
    /// together. 0 without `sync_writes`. With it, it is
    /// [`Report::log_written_to`].
    pub log_forced_to_disk: u64,
    /// Count: the size of the log file in bytes just before the last close:
    /// its header, and the records of the keys that were put beside the
    /// lookups and are in no save point yet. Without reader threads it is
    /// the header alone, for every key type. With them the records hold
    /// the keys, so it is larger for `text` than for the three key types
    /// of 8 bytes.
    pub log_bytes_before_close: u64,
    /// Count: the entries the reopen put back from the log. The store was
    /// closed before it, so there are none.
    pub entries_recovered: u64,
    /// Count: the keys all nearest searches returned together. A search
    /// returns the keys it asked for, or every key of the store when the
    /// store holds fewer.
    pub nearest_keys_found: u64,
    /// Count: the bucket files one nearest search read, on average: the
    /// files all nearest searches read, as the store counted them, divided
    /// by the searches.
    pub files_read_per_nearest: f64,

    /// Timing: puts per second. The time is that of the puts before the
    /// reopen and of the close after them, which writes the last buckets.
    pub puts_per_second: f64,
    /// Timing: deletes per second.
    pub deletes_per_second: f64,
    /// Timing: lookups per second, of all reader threads together.
    pub lookups_per_second: f64,
    /// Timing: the average time of one scan.
    pub average_scan_time: Duration,
    /// Timing: the average time of one nearest search.
    pub average_nearest_time: Duration,
}

/// The kind of a row whose value is the same in every run.
const COUNT: &str = "count";

/// The kind of a count that depends on timing in this run.
const BY_TIMING: &str = "by timing";

impl fmt::Display for Report {
    /// The report as one table: the configuration, the counts, the timings.
    /// A count that depends on timing in this run has the kind `by timing`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let config = &self.config;
        let microseconds = |time: Duration| format!("{:.1}", time.as_secs_f64() * 1_000_000.0);
        // With several writers the order of the puts depends on timing.
        let by_order = if config.writers > 1 { BY_TIMING } else { COUNT };
        let rows: [(&str, &str, String); 34] = [
            ("setting", "pattern", config.pattern.to_string()),
            ("setting", "keys", config.keys.to_string()),
            ("setting", "seed", config.seed.to_string()),
            (
                "setting",
                "bucket capacity",
                config.bucket_capacity.to_string(),
            ),
            ("setting", "lookups", config.lookups.to_string()),
            ("setting", "scans", config.scans.to_string()),
            (
                "setting",
                "scan width (keys)",
                config.scan_width.to_string(),
            ),
            (
                "setting",
                "sync writes",
                if config.sync_writes { "on" } else { "off" }.to_string(),
            ),
            ("setting", "deletes", config.deletes.to_string()),
            ("setting", "writer threads", config.writers.to_string()),
            ("setting", "reader threads", config.readers.to_string()),
            ("setting", "key type", config.key_type.name().to_string()),
            (
                "setting",
                "nearest searches",
                config.nearest_searches().to_string(),
            ),
            ("setting", "nearest k", config.nearest_k.to_string()),
            (COUNT, "keys put", self.keys_put.to_string()),
            (COUNT, "keys deleted", self.keys_deleted.to_string()),
            (COUNT, "lookups found", self.lookups_found.to_string()),
            (
                COUNT,
                "lookups not found",
                self.lookups_not_found.to_string(),
            ),
            (COUNT, "scan entries", self.scan_entries.to_string()),
            (by_order, "bucket files", self.bucket_files.to_string()),
            (by_order, "bytes on disk", self.bytes_on_disk.to_string()),
            (
                by_order,
                "files per lookup",
                format!("{:.3}", self.files_read_per_lookup),
            ),
            (
                by_order,
                "files per scan",
                format!("{:.3}", self.files_read_per_scan),
            ),
            (by_order, "log written to", self.log_written_to.to_string()),
            (
                by_order,
                "log forced to disk",
                self.log_forced_to_disk.to_string(),
            ),
            (
                COUNT,
                "log bytes at close",
                self.log_bytes_before_close.to_string(),
            ),
            (
                COUNT,
                "entries recovered",
                self.entries_recovered.to_string(),
            ),
            (
                COUNT,
                "nearest keys found",
                self.nearest_keys_found.to_string(),
            ),
            (
                by_order,
                "files per nearest",
                format!("{:.3}", self.files_read_per_nearest),
            ),
            (
                "timing",
                "puts per second",
                format!("{:.0}", self.puts_per_second),
            ),
            (
                "timing",
                "deletes per second",
                format!("{:.0}", self.deletes_per_second),
            ),
            (
                "timing",
                "lookups per second",
                format!("{:.0}", self.lookups_per_second),
            ),
            (
                "timing",
                "average scan (us)",
                microseconds(self.average_scan_time),
            ),
            (
                "timing",
                "average nearest (us)",
                microseconds(self.average_nearest_time),
            ),
        ];
        writeln!(f, "{:<10}  {:<20}  {:>14}", "kind", "measure", "value")?;
        writeln!(f, "{:-<10}  {:-<20}  {:->14}", "", "", "")?;
        for (kind, measure, value) in rows {
            writeln!(f, "{kind:<10}  {measure:<20}  {value:>14}")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Pattern;
    use pli_local::KeyType;

    /// A report with made-up numbers, with or without the forcing.
    fn report(sync_writes: bool) -> Report {
        Report {
            config: Config {
                keys: 1_000,
                pattern: Pattern::Drifting,
                seed: 7,
                bucket_capacity: 64,
                lookups: 200,
                scans: 20,
                scan_width: 10,
                sync_writes,
                deletes: 0,
                writers: 1,
                readers: 0,
                key_type: KeyType::U64,
                nearest: Some(50),
                nearest_k: 4,
            },
            keys_put: 1_000,
            keys_deleted: 0,
            lookups_found: 200,
            lookups_not_found: 0,
            scan_entries: 200,
            bucket_files: 16,
            bytes_on_disk: 32_808,
            files_read_per_lookup: 1.25,
            files_read_per_scan: 2.0,
            log_written_to: 1_000,
            log_forced_to_disk: if sync_writes { 1_000 } else { 0 },
            log_bytes_before_close: 12,
            entries_recovered: 0,
            nearest_keys_found: 200,
            files_read_per_nearest: 1.5,
            puts_per_second: 123_456.7,
            deletes_per_second: 0.0,
            lookups_per_second: 2_345.2,
            average_scan_time: Duration::from_nanos(1_234_560),
            average_nearest_time: Duration::from_nanos(98_760),
        }
    }

    #[test]
    fn the_report_is_printed_as_one_table() {
        let expected = "\
kind        measure                        value
----------  --------------------  --------------
setting     pattern                     drifting
setting     keys                            1000
setting     seed                               7
setting     bucket capacity                   64
setting     lookups                          200
setting     scans                             20
setting     scan width (keys)                 10
setting     sync writes                      off
setting     deletes                            0
setting     writer threads                     1
setting     reader threads                     0
setting     key type                         u64
setting     nearest searches                  50
setting     nearest k                          4
count       keys put                        1000
count       keys deleted                       0
count       lookups found                    200
count       lookups not found                  0
count       scan entries                     200
count       bucket files                      16
count       bytes on disk                  32808
count       files per lookup               1.250
count       files per scan                 2.000
count       log written to                  1000
count       log forced to disk                 0
count       log bytes at close                12
count       entries recovered                  0
count       nearest keys found               200
count       files per nearest              1.500
timing      puts per second               123457
timing      deletes per second                 0
timing      lookups per second              2345
timing      average scan (us)             1234.6
timing      average nearest (us)            98.8
";
        assert_eq!(report(false).to_string(), expected);
    }

    #[test]
    fn the_table_shows_the_setting_and_the_count_of_forced_writes() {
        let table = report(true).to_string();
        let off = report(false).to_string();
        let changed: Vec<(&str, &str)> = table
            .lines()
            .zip(off.lines())
            .filter(|(on, off)| on != off)
            .collect();
        assert_eq!(
            changed,
            [
                (
                    "setting     sync writes                       on",
                    "setting     sync writes                      off"
                ),
                (
                    "count       log forced to disk              1000",
                    "count       log forced to disk                 0"
                ),
            ]
        );
    }

    #[test]
    fn the_table_shows_the_deletes_and_the_threads_with_their_counts() {
        let mut report = report(true);
        report.config.deletes = 300;
        report.config.readers = 4;
        report.keys_put = 2_000;
        report.keys_deleted = 300;
        report.lookups_found = 140;
        report.lookups_not_found = 60;
        report.log_written_to = 2_300;
        report.log_forced_to_disk = 2_300;
        report.log_bytes_before_close = 33_012;
        report.deletes_per_second = 987.6;
        let table = report.to_string();
        for row in [
            "setting     deletes                          300",
            "setting     writer threads                     1",
            "setting     reader threads                     4",
            "count       keys put                        2000",
            "count       keys deleted                     300",
            "count       lookups found                    140",
            "count       lookups not found                 60",
            "count       log written to                  2300",
            "count       log forced to disk              2300",
            "count       log bytes at close             33012",
            "count       entries recovered                  0",
            "timing      deletes per second               988",
        ] {
            assert!(table.lines().any(|line| line == row), "{row}\n{table}");
        }
        // With one writer thread no count depends on timing.
        assert!(!table.contains(BY_TIMING));
    }

    #[test]
    fn the_table_has_a_setting_row_with_the_key_type() {
        let u64_keys = report(false).to_string();
        for (key_type, row) in [
            (
                KeyType::U64,
                "setting     key type                         u64",
            ),
            (
                KeyType::I64,
                "setting     key type                         i64",
            ),
            (
                KeyType::Float,
                "setting     key type                       float",
            ),
            (
                KeyType::Text,
                "setting     key type                        text",
            ),
        ] {
            let mut report = report(false);
            report.config.key_type = key_type;
            let table = report.to_string();
            assert_eq!(table.lines().filter(|line| *line == row).count(), 1);
            // No other row changes with the key type.
            let changed = table.lines().zip(u64_keys.lines()).filter(|(a, b)| a != b);
            assert_eq!(changed.count(), usize::from(key_type != KeyType::U64));
        }
    }

    #[test]
    fn with_several_writers_the_counts_that_follow_the_order_are_marked() {
        let mut several = report(true);
        several.config.writers = 4;
        several.log_written_to = 734;
        several.log_forced_to_disk = 734;
        let table = several.to_string();
        let marked: Vec<&str> = table
            .lines()
            .filter(|line| line.starts_with(BY_TIMING))
            .collect();
        assert_eq!(
            marked,
            [
                "by timing   bucket files                      16",
                "by timing   bytes on disk                  32808",
                "by timing   files per lookup               1.250",
                "by timing   files per scan                 2.000",
                "by timing   log written to                   734",
                "by timing   log forced to disk               734",
                "by timing   files per nearest              1.500",
            ]
        );
        // Every other row is as with one writer, but for the setting.
        let mut one = several.clone();
        one.config.writers = 1;
        let one = one.to_string();
        let changed = table.lines().zip(one.lines()).filter(|(a, b)| a != b);
        assert_eq!(changed.count(), 8);
        assert!(table.contains("setting     writer threads                     4"));
        assert!(table.contains("count       keys put                        1000"));
        assert!(table.contains("count       log bytes at close                12"));
    }

    #[test]
    fn the_table_shows_the_nearest_searches_with_their_counts_and_their_time() {
        let mut report = report(false);
        report.config.nearest = Some(120);
        report.config.nearest_k = 10;
        report.nearest_keys_found = 1_200;
        report.files_read_per_nearest = 2.0 / 3.0;
        report.average_nearest_time = Duration::from_nanos(12_340);
        let table = report.to_string();
        let rows = [
            "setting     nearest searches                 120",
            "setting     nearest k                         10",
            "count       nearest keys found              1200",
            "count       files per nearest              0.667",
            "timing      average nearest (us)            12.3",
        ];
        for row in rows {
            assert_eq!(table.lines().filter(|line| *line == row).count(), 1);
        }
        // No other row changes.
        let before = self::report(false).to_string();
        let changed = table.lines().zip(before.lines()).filter(|(a, b)| a != b);
        assert_eq!(changed.count(), rows.len());

        // The row of the searches is the number of the run: without one
        // asked for, 100 on number keys and none on text keys.
        report.config.nearest = None;
        let table = report.to_string();
        assert!(table.contains("setting     nearest searches                 100"));
        report.config.key_type = KeyType::Text;
        let table = report.to_string();
        assert!(table.contains("setting     nearest searches                   0"));
    }
}
