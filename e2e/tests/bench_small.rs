//! The performance program at a small size: one run of each load pattern on
//! a temporary folder. The exact counts of the report are checked against
//! values worked out here from the configuration and from the file formats.
//! No timing is checked: timings are reported and never fail anything.

use std::fs;

use pli_bench::{run, Config, Pattern};
use pli_local::{Interval, Store};

const KEYS: u64 = 1_000;
/// Not a divisor of the number of keys, so the last bucket is partly filled.
const BUCKET_CAPACITY: u64 = 64;
const LOOKUPS: u64 = 200;
const SCANS: u64 = 20;
const SCAN_WIDTH: u64 = 10;

/// 1,000 keys in buckets of 64: 15 full buckets and one with the last 40.
const BUCKET_FILES: u64 = 16;

/// The bytes of the files of the run. The value of a key is 8 bytes.
///
/// A bucket file is a header of 20 bytes, 24 bytes and the value for every
/// entry, and a checksum of 4 bytes. The store list is a header of 36 bytes,
/// 24 bytes for every bucket file, and a checksum of 4 bytes.
const BYTES_ON_DISK: u64 = BUCKET_FILES * (20 + 4) + KEYS * (24 + 8) + 36 + BUCKET_FILES * 24 + 4;

fn config(pattern: Pattern) -> Config {
    Config {
        keys: KEYS as usize,
        pattern,
        seed: 2026,
        bucket_capacity: BUCKET_CAPACITY as usize,
        lookups: LOOKUPS as usize,
        scans: SCANS as usize,
        scan_width: SCAN_WIDTH as usize,
    }
}

#[test]
fn a_small_run_of_each_pattern_reports_the_expected_counts() {
    assert_eq!(BUCKET_FILES, KEYS.div_ceil(BUCKET_CAPACITY));
    for pattern in [Pattern::Sequential, Pattern::Random, Pattern::Drifting] {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("store");
        let config = config(pattern);
        let report = run(&config, &path).expect("run");

        assert_eq!(report.config, config, "{pattern}");
        assert_eq!(report.keys_put, KEYS, "{pattern}");
        // Every lookup looks for a key that was put, and finds it.
        assert_eq!(report.lookups_found, LOOKUPS, "{pattern}");
        // No key is put twice, and every scan covers 10 keys.
        assert_eq!(report.scan_entries, SCANS * SCAN_WIDTH, "{pattern}");
        assert_eq!(report.bucket_files, BUCKET_FILES, "{pattern}");
        assert_eq!(report.bytes_on_disk, BYTES_ON_DISK, "{pattern}");

        // The folder holds what the report says: the bucket files and the
        // store list.
        let names: Vec<String> = fs::read_dir(&path)
            .expect("read the folder")
            .map(|entry| entry.expect("a folder entry").file_name())
            .map(|name| name.to_string_lossy().into_owned())
            .collect();
        assert_eq!(names.len() as u64, BUCKET_FILES + 1, "{pattern}");
        let buckets = names.iter().filter(|n| n.starts_with("bucket-")).count();
        assert_eq!(buckets as u64, BUCKET_FILES, "{pattern}");

        // The run left a closed store that holds every key once.
        let store = Store::open(&path).expect("open the store of the run");
        let everything = Interval::new(0, u64::MAX).expect("low <= high");
        let entries = store.scan(everything).expect("scan");
        assert_eq!(entries.len() as u64, KEYS, "{pattern}");
        store.close().expect("close");
    }
}

#[test]
fn the_same_seed_gives_the_same_store_and_another_seed_another_one() {
    let keys_of = |pattern: Pattern, seed: u64| -> Vec<u64> {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let config = Config {
            seed,
            ..config(pattern)
        };
        run(&config, folder.path()).expect("run");
        let store = Store::open(folder.path()).expect("open the store of the run");
        let everything = Interval::new(0, u64::MAX).expect("low <= high");
        let entries = store.scan(everything).expect("scan");
        entries.into_iter().map(|(key, _)| key).collect()
    };
    for pattern in [Pattern::Sequential, Pattern::Random, Pattern::Drifting] {
        let one = keys_of(pattern, 1);
        assert_eq!(one, keys_of(pattern, 1), "{pattern}");
        assert_ne!(one, keys_of(pattern, 2), "{pattern}");
    }
}

#[test]
fn a_scan_wider_than_the_store_and_a_run_without_lookups() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let config = Config {
        keys: 30,
        pattern: Pattern::Drifting,
        seed: 3,
        bucket_capacity: 10,
        lookups: 0,
        scans: 5,
        scan_width: 100,
    };
    let report = run(&config, folder.path()).expect("run");
    assert_eq!(report.keys_put, 30);
    assert_eq!(report.lookups_found, 0);
    // Each of the 5 scans covers all 30 keys.
    assert_eq!(report.scan_entries, 150);
    // The last put fills the third bucket: no partly filled one is left.
    assert_eq!(report.bucket_files, 3);
}
