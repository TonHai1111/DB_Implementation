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
/// the lookups, run the scans, close. The value of a key is the key itself,
/// as eight bytes. Every lookup looks for a key that was put, chosen at
/// random. Every scan covers `scan_width` of the keys that were put, from a
/// key chosen at random up to the key that many places above it in key
/// order, so it returns that many entries; with fewer keys than that it
/// covers all of them.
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
    };
    let keys = keys(config.pattern, config.keys, config.seed);

    // Put the keys, and close.
    let mut store = Store::open_with(folder, options)?;
    let started = Instant::now();
    for &key in &keys {
        store.put(key, &value_of(key))?;
    }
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
            // 15 full buckets of 16 and one with the last 10 keys.
            assert_eq!(report.bucket_files, 16);
        }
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
