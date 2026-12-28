//! What one run of the performance program found.

use std::fmt;
use std::time::Duration;

use crate::Config;

/// The report of one run: exact counts and timings.
///
/// The counts are the same on every machine and for every run of the same
/// configuration, so a test can check them. The timings are not: they are
/// reported and never a reason to fail.
#[derive(Debug, Clone, PartialEq)]
pub struct Report {
    /// The configuration of the run.
    pub config: Config,

    /// Count: the keys that were put.
    pub keys_put: u64,
    /// Count: the lookups that found their key, with the value put for it.
    pub lookups_found: u64,
    /// Count: the entries returned by all scans together.
    pub scan_entries: u64,
    /// Count: the bucket files in the folder after the run.
    pub bucket_files: u64,
    /// Count: the bytes of all files in the folder after the run: the bucket
    /// files, the store list and the log, which is empty after the close.
    pub bytes_on_disk: u64,
    /// Count: the bucket files one lookup read, on average: the files all
    /// lookups read, as the store counted them, divided by the lookups.
    pub files_read_per_lookup: f64,
    /// Count: the bucket files one scan read, on average: the files all
    /// scans read, as the store counted them, divided by the scans.
    pub files_read_per_scan: f64,
    /// Count: the times the store forced its log to disk for a put, as the
    /// store counted them. 0 without `sync_writes`, and the number of keys
    /// put with it.
    pub log_forced_to_disk: u64,

    /// Timing: puts per second. The time is that of all puts and of the
    /// close after them, which writes the last bucket.
    pub puts_per_second: f64,
    /// Timing: lookups per second.
    pub lookups_per_second: f64,
    /// Timing: the average time of one scan.
    pub average_scan_time: Duration,
}

impl fmt::Display for Report {
    /// The report as one table: the configuration, the counts, the timings.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let config = &self.config;
        let microseconds = self.average_scan_time.as_secs_f64() * 1_000_000.0;
        let rows: [(&str, String); 19] = [
            ("pattern", config.pattern.to_string()),
            ("keys", config.keys.to_string()),
            ("seed", config.seed.to_string()),
            ("bucket capacity", config.bucket_capacity.to_string()),
            ("lookups", config.lookups.to_string()),
            ("scans", config.scans.to_string()),
            ("scan width (keys)", config.scan_width.to_string()),
            (
                "sync writes",
                if config.sync_writes { "on" } else { "off" }.to_string(),
            ),
            ("keys put", self.keys_put.to_string()),
            ("lookups found", self.lookups_found.to_string()),
            ("scan entries", self.scan_entries.to_string()),
            ("bucket files", self.bucket_files.to_string()),
            ("bytes on disk", self.bytes_on_disk.to_string()),
            (
                "files per lookup",
                format!("{:.3}", self.files_read_per_lookup),
            ),
            ("files per scan", format!("{:.3}", self.files_read_per_scan)),
            ("log forced to disk", self.log_forced_to_disk.to_string()),
            ("puts per second", format!("{:.0}", self.puts_per_second)),
            (
                "lookups per second",
                format!("{:.0}", self.lookups_per_second),
            ),
            ("average scan (us)", format!("{microseconds:.1}")),
        ];
        writeln!(f, "{:<10}  {:<18}  {:>14}", "kind", "measure", "value")?;
        writeln!(f, "{:-<10}  {:-<18}  {:->14}", "", "", "")?;
        for (number, (measure, value)) in rows.iter().enumerate() {
            let kind = match number {
                0..=7 => "setting",
                8..=15 => "count",
                _ => "timing",
            };
            writeln!(f, "{kind:<10}  {measure:<18}  {value:>14}")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Pattern;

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
            },
            keys_put: 1_000,
            lookups_found: 200,
            scan_entries: 200,
            bucket_files: 16,
            bytes_on_disk: 32_808,
            files_read_per_lookup: 1.25,
            files_read_per_scan: 2.0,
            log_forced_to_disk: if sync_writes { 1_000 } else { 0 },
            puts_per_second: 123_456.7,
            lookups_per_second: 2_345.2,
            average_scan_time: Duration::from_nanos(1_234_560),
        }
    }

    #[test]
    fn the_report_is_printed_as_one_table() {
        let expected = "\
kind        measure                      value
----------  ------------------  --------------
setting     pattern                   drifting
setting     keys                          1000
setting     seed                             7
setting     bucket capacity                 64
setting     lookups                        200
setting     scans                           20
setting     scan width (keys)               10
setting     sync writes                    off
count       keys put                      1000
count       lookups found                  200
count       scan entries                   200
count       bucket files                    16
count       bytes on disk                32808
count       files per lookup             1.250
count       files per scan               2.000
count       log forced to disk               0
timing      puts per second             123457
timing      lookups per second            2345
timing      average scan (us)           1234.6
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
                    "setting     sync writes                     on",
                    "setting     sync writes                    off"
                ),
                (
                    "count       log forced to disk            1000",
                    "count       log forced to disk               0"
                ),
            ]
        );
    }
}
