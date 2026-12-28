//! One run of the performance program.

use std::fs;
use std::io;
use std::path::Path;
use std::time::{Duration, Instant};

use pli_local::{Interval, Options, Store};

use crate::keys::keys;
use crate::rng::Rng;
use crate::{Config, Error, Report};

/// What the name of every bucket file of the store starts with.
const BUCKET_FILE_PREFIX: &str = "bucket-";

/// Runs the workload of `config` on a new store in `folder`, and returns
/// what it counted and how long it took.
///
/// One run: open a store on the folder, put the keys, close, reopen, run
/// the lookups, run the scans, close. The store has the bucket capacity of
/// the configuration and the default number of open buckets, and it forces
/// every put to disk when the configuration says so. The value of a key is the key itself,
/// as eight bytes. Every lookup looks for a key that was put, chosen at
/// random. Every scan covers `scan_width` of the keys that were put, from a
/// key chosen at random up to the key that many places above it in key
/// order, so it returns that many entries; with fewer keys than that it
/// covers all of them. The bucket files the lookups and the scans read
/// are counted by the store, and reported as an average for one lookup and
/// for one scan. The times the log was forced to disk for a put are counted
/// by the store too.
///
/// The folder must be missing or empty. It holds the closed store when the
/// run is over. A bucket capacity of 0 is an error of the store.
pub fn run(config: &Config, folder: &Path) -> Result<Report, Error> {
    match fs::read_dir(folder) {
        Ok(mut entries) => {
            if entries.next().is_some() {
                return Err(Error::FolderNotEmpty);
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let options = Options {
        bucket_capacity: config.bucket_capacity,
        sync_writes: config.sync_writes,
        ..Options::default()
    };
    let keys = keys(config.pattern, config.keys, config.seed);

    // Put the keys, and close.
    let mut store = Store::open_with(folder, options)?;
    let started = Instant::now();
    for &key in &keys {
        store.put(key, &value_of(key))?;
    }
    // The count is that of this store: it starts again at the reopen.
    let log_forced_to_disk = store.counts().log_forced_to_disk;
    store.close()?;
    let put_time = started.elapsed();

    // Reopen. The lookups and the scans get random numbers of their own, so
    // they do not follow the order the keys were put in.
    let store = Store::open_with(folder, options)?;
    let mut rng = Rng::new(!config.seed);

    let lookups = if keys.is_empty() { 0 } else { config.lookups };
    let mut lookups_found = 0;
    let started = Instant::now();
    for _ in 0..lookups {
        let key = keys[rng.below(keys.len() as u64) as usize];
        if store.get(key)? == Some(value_of(key).to_vec()) {
            lookups_found += 1;
        }
    }
    let lookup_time = started.elapsed();
    let files_read_by_lookups = store.counts().files_read_by_get;

    let mut sorted = keys.clone();
    sorted.sort_unstable();
    let width = config.scan_width.min(sorted.len());
    let scans = if width == 0 { 0 } else { config.scans };
    let mut scan_entries = 0;
    let started = Instant::now();
    for _ in 0..scans {
        let first = rng.below((sorted.len() - width + 1) as u64) as usize;
        let range =
            Interval::new(sorted[first], sorted[first + width - 1]).expect("the keys are sorted");
        scan_entries += store.scan(range)?.len() as u64;
    }
    let scan_time = started.elapsed();
    let files_read_by_scans = store.counts().files_read_by_scan;
    store.close()?;

    let mut bucket_files = 0;
    let mut bytes_on_disk = 0;
    for entry in fs::read_dir(folder)? {
        let entry = entry?;
        bytes_on_disk += entry.metadata()?.len();
        if entry
            .file_name()
            .to_string_lossy()
            .starts_with(BUCKET_FILE_PREFIX)
        {
            bucket_files += 1;
        }
    }

    Ok(Report {
        config: *config,
        keys_put: keys.len() as u64,
        lookups_found,
        scan_entries,
        bucket_files,
        bytes_on_disk,
        files_read_per_lookup: average(files_read_by_lookups, lookups),
        files_read_per_scan: average(files_read_by_scans, scans),
        log_forced_to_disk,
        puts_per_second: per_second(keys.len(), put_time),
        lookups_per_second: per_second(lookups, lookup_time),
        average_scan_time: if scans == 0 {
            Duration::ZERO
        } else {
            scan_time.div_f64(scans as f64)
        },
    })
}

/// The value that is put for `key`.
fn value_of(key: u64) -> [u8; 8] {
    key.to_le_bytes()
}

/// The average of `total` over `count` things. 0 when there was nothing.
fn average(total: u64, count: usize) -> f64 {
    if count == 0 {
        0.0
    } else {
        total as f64 / count as f64
    }
}

/// How many of `count` things were done in one second, when all of them
/// took `time`. 0 when nothing was done or no time was measured.
fn per_second(count: usize, time: Duration) -> f64 {
    if count == 0 || time.is_zero() {
        0.0
    } else {
        count as f64 / time.as_secs_f64()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Pattern;

    fn config(pattern: Pattern) -> Config {
        Config {
            keys: 250,
            pattern,
            seed: 11,
            bucket_capacity: 16,
            lookups: 40,
            scans: 6,
            scan_width: 9,
            sync_writes: false,
        }
    }

    fn folder() -> tempfile::TempDir {
        tempfile::tempdir().expect("a temporary folder")
    }

    #[test]
    fn run_counts_what_the_configuration_asks_for_in_every_pattern() {
        for pattern in Pattern::ALL {
            let folder = folder();
            let config = config(pattern);
            let report = run(&config, folder.path()).expect("run");
            assert_eq!(report.config, config);
            assert_eq!(report.keys_put, 250);
            assert_eq!(report.lookups_found, 40);
            assert_eq!(report.scan_entries, 6 * 9);
            // 250 keys in buckets of 16: at most 15 buckets get full, and
            // the last close writes every open bucket that holds entries,
            // at most 16 of them. No fewer than 16 files hold 250 keys.
            assert_eq!(report.bucket_files, bucket_files_in(folder.path()));
            assert!((16..=31).contains(&report.bucket_files), "{pattern}");
            // Every key is in a file, and no lookup or scan reads more
            // files than there are.
            let files = report.bucket_files as f64;
            assert!((1.0..=files).contains(&report.files_read_per_lookup));
            assert!((1.0..=files).contains(&report.files_read_per_scan));
            assert_eq!(report.log_forced_to_disk, 0);
        }
    }

    #[test]
    fn with_sync_writes_the_log_is_forced_to_disk_once_for_every_put() {
        for pattern in Pattern::ALL {
            let with = Config {
                sync_writes: true,
                ..config(pattern)
            };
            let forced = run(&with, folder().path()).expect("run");
            assert_eq!(forced.config, with);
            assert_eq!(forced.log_forced_to_disk, 250, "{pattern}");

            // Every other count is that of the run without the option.
            let plain = run(&config(pattern), folder().path()).expect("run");
            assert_eq!(plain.log_forced_to_disk, 0, "{pattern}");
            assert_eq!(forced.keys_put, plain.keys_put);
            assert_eq!(forced.lookups_found, plain.lookups_found);
            assert_eq!(forced.scan_entries, plain.scan_entries);
            assert_eq!(forced.bucket_files, plain.bucket_files);
            assert_eq!(forced.bytes_on_disk, plain.bytes_on_disk);
            assert_eq!(forced.files_read_per_lookup, plain.files_read_per_lookup);
            assert_eq!(forced.files_read_per_scan, plain.files_read_per_scan);
        }
    }

    /// The bucket files in the folder.
    fn bucket_files_in(folder: &Path) -> u64 {
        fs::read_dir(folder)
            .expect("read the folder")
            .map(|entry| entry.expect("an entry").file_name())
            .filter(|name| name.to_string_lossy().starts_with(BUCKET_FILE_PREFIX))
            .count() as u64
    }

    #[test]
    fn ascending_keys_fill_one_bucket_after_the_other() {
        // The keys of a full bucket are all below the keys that follow, so
        // after every split the next keys all go to the upper half: 15 full
        // buckets of 16 and one with the last 10 keys.
        let folder = folder();
        let report = run(&config(Pattern::Sequential), folder.path()).expect("run");
        assert_eq!(report.bucket_files, 16);
        // No two files hold keys in the same range, so a lookup reads the
        // one file that holds its key.
        assert_eq!(report.files_read_per_lookup, 1.0);
        // A scan of 9 keys next to each other reads one file, or two when
        // it crosses from one file to the next.
        assert!((1.0..=2.0).contains(&report.files_read_per_scan));
    }

    #[test]
    fn the_files_read_are_the_ones_the_store_counts() {
        // The same lookups and scans again, on the store the run left.
        let folder = folder();
        let config = config(Pattern::Random);
        let report = run(&config, folder.path()).expect("run");

        let keys = keys(config.pattern, config.keys, config.seed);
        let mut sorted = keys.clone();
        sorted.sort_unstable();
        let store = Store::open(folder.path()).expect("open the store of the run");
        let mut rng = Rng::new(!config.seed);
        for _ in 0..config.lookups {
            let key = keys[rng.below(keys.len() as u64) as usize];
            store.get(key).expect("get");
        }
        for _ in 0..config.scans {
            let first = rng.below((sorted.len() - config.scan_width + 1) as u64) as usize;
            let last = sorted[first + config.scan_width - 1];
            let range = Interval::new(sorted[first], last).expect("the keys are sorted");
            store.scan(range).expect("scan");
        }
        let counts = store.counts();
        assert_eq!(
            report.files_read_per_lookup,
            counts.files_read_by_get as f64 / 40.0
        );
        assert_eq!(
            report.files_read_per_scan,
            counts.files_read_by_scan as f64 / 6.0
        );
        assert_eq!(report.bucket_files, counts.bucket_files);
    }

    #[test]
    fn average_is_zero_when_there_was_nothing() {
        assert_eq!(average(7, 0), 0.0);
        assert_eq!(average(7, 2), 3.5);
        assert_eq!(average(0, 2), 0.0);
    }

    #[test]
    fn run_leaves_a_closed_store_with_the_keys_of_the_pattern() {
        let folder = folder();
        let config = config(Pattern::Drifting);
        let report = run(&config, folder.path()).expect("run");

        let store = Store::open(folder.path()).expect("open the store of the run");
        let everything = Interval::new(0, u64::MAX).expect("low <= high");
        let entries = store.scan(everything).expect("scan");
        let mut expected = keys(Pattern::Drifting, 250, 11);
        expected.sort_unstable();
        let found: Vec<u64> = entries.iter().map(|(key, _)| *key).collect();
        assert_eq!(found, expected);
        for (key, value) in entries {
            assert_eq!(value, key.to_le_bytes());
        }

        let on_disk: u64 = fs::read_dir(folder.path())
            .expect("read the folder")
            .map(|entry| entry.expect("an entry").metadata().expect("metadata").len())
            .sum();
        assert_eq!(report.bytes_on_disk, on_disk);
    }

    #[test]
    fn the_same_configuration_gives_the_same_counts() {
        let config = config(Pattern::Random);
        let one = run(&config, folder().path()).expect("run");
        let two = run(&config, folder().path()).expect("run");
        assert_eq!(one.bytes_on_disk, two.bytes_on_disk);
        assert_eq!(one.scan_entries, two.scan_entries);
        assert_eq!(one.lookups_found, two.lookups_found);
        assert_eq!(one.bucket_files, two.bucket_files);
        assert_eq!(one.files_read_per_lookup, two.files_read_per_lookup);
        assert_eq!(one.files_read_per_scan, two.files_read_per_scan);
    }

    #[test]
    fn a_scan_wider_than_the_store_covers_all_keys() {
        let mut config = config(Pattern::Sequential);
        config.keys = 5;
        config.scan_width = 9;
        let report = run(&config, folder().path()).expect("run");
        assert_eq!(report.scan_entries, 6 * 5);
        assert_eq!(report.bucket_files, 1);
    }

    #[test]
    fn a_run_with_no_keys_finds_nothing() {
        let mut config = config(Pattern::Random);
        config.keys = 0;
        let report = run(&config, folder().path()).expect("run");
        assert_eq!(report.keys_put, 0);
        assert_eq!(report.lookups_found, 0);
        assert_eq!(report.scan_entries, 0);
        assert_eq!(report.bucket_files, 0);
        assert_eq!(report.files_read_per_lookup, 0.0);
        assert_eq!(report.files_read_per_scan, 0.0);
        assert_eq!(report.lookups_per_second, 0.0);
        assert_eq!(report.average_scan_time, Duration::ZERO);
    }

    #[test]
    fn a_run_with_no_lookups_and_no_scans_only_puts() {
        let mut config = config(Pattern::Sequential);
        config.lookups = 0;
        config.scans = 0;
        let report = run(&config, folder().path()).expect("run");
        assert_eq!(report.keys_put, 250);
        assert_eq!(report.lookups_found, 0);
        assert_eq!(report.scan_entries, 0);
        assert_eq!(report.bucket_files, 16);
        assert_eq!(report.files_read_per_lookup, 0.0);
        assert_eq!(report.files_read_per_scan, 0.0);
    }

    #[test]
    fn run_makes_a_missing_folder() {
        let parent = folder();
        let missing = parent.path().join("run");
        run(&config(Pattern::Sequential), &missing).expect("run");
        assert!(missing.join("bucket-000001").is_file());
    }

    #[test]
    fn run_refuses_a_folder_that_is_not_empty_and_changes_nothing_in_it() {
        let folder = folder();
        let config = config(Pattern::Sequential);
        run(&config, folder.path()).expect("the first run");
        let files = || {
            fs::read_dir(folder.path())
                .expect("read the folder")
                .count()
        };
        let before = files();
        let again = run(&config, folder.path());
        assert!(matches!(again, Err(Error::FolderNotEmpty)));
        assert_eq!(files(), before);
    }

    #[test]
    fn a_bucket_capacity_of_zero_is_the_error_of_the_store() {
        let mut config = config(Pattern::Sequential);
        config.bucket_capacity = 0;
        let result = run(&config, folder().path());
        assert!(matches!(
            result,
            Err(Error::Store(pli_local::Error::ZeroBucketCapacity))
        ));
    }

    #[test]
    fn per_second_is_zero_when_nothing_was_done_or_measured() {
        assert_eq!(per_second(0, Duration::from_secs(1)), 0.0);
        assert_eq!(per_second(10, Duration::ZERO), 0.0);
        assert_eq!(per_second(10, Duration::from_millis(500)), 20.0);
    }
}
