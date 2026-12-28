//! The performance program at a small size: one run of each load pattern on
//! a temporary folder. The exact counts of the report are checked against
//! values worked out here from the configuration, from the file formats and
//! from the rule the store routes keys by. No timing is checked: timings are
//! reported and never fail anything.
//!
//! A run writes far less than the 64 MiB of log at which the store makes a
//! save point by itself, so its only save points are its two closes, and
//! the bucket files are the ones of a store with no log.
//!
//! The store of a run has several open buckets, so the number of its bucket
//! files depends on the keys and on the order they arrive in. The test
//! reads that order back from the bucket files and works the number out
//! with a small model of the open buckets, written here.
//!
//! A run with `--sync-writes`, the option to force every put to disk, is
//! checked too: the log is forced to disk once for every key, and every
//! other count is that of the run without the option. No test cuts the
//! power, so this shows that the forcing happens, by its count, and not
//! that the disk kept the data.

use std::fs;
use std::path::Path;

use pli_bench::{run, Config, Pattern};
use pli_engine::read_bucket_file;
use pli_local::{Interval, Options, Store};

const KEYS: u64 = 1_000;
/// Not a divisor of the number of keys, so the last bucket is partly filled.
const BUCKET_CAPACITY: u64 = 64;
const LOOKUPS: u64 = 200;
const SCANS: u64 = 20;
const SCAN_WIDTH: u64 = 10;

/// The bucket files of the sequential pattern. Its keys ascend, so the keys
/// of a full bucket are all below the keys that follow: after every split
/// the next keys all go to the upper half, and the buckets fill one after
/// the other. 1,000 keys in buckets of 64: 15 full buckets and one with the
/// last 40.
const SEQUENTIAL_BUCKET_FILES: u64 = 16;

/// What a store holds after its keys were put and it was closed.
#[derive(Debug, PartialEq, Eq)]
struct Expected {
    /// The bucket files in the folder.
    bucket_files: u64,
    /// The open buckets, each with its owned range in the store list.
    open_buckets: u64,
}

impl Expected {
    /// The bytes of the files of a run with this many keys. The value of a
    /// key is 8 bytes.
    ///
    /// A bucket file is a header of 20 bytes, 25 bytes and the value for
    /// every entry, which is a put, and a checksum of 4 bytes. The store list is a header
    /// of 36 bytes, 24 bytes for every bucket file, 8 bytes for the number
    /// of open buckets, 16 bytes for the owned range of each, and a
    /// checksum of 4 bytes. The log is empty after the close, which is a
    /// save point: the 12 bytes of its header, a marker of 8 bytes and a
    /// version of 4.
    fn bytes_on_disk(&self, keys: u64) -> u64 {
        let bucket_files = self.bucket_files * (20 + 4) + keys * (25 + 8);
        let store_list = 36 + self.bucket_files * 24 + 8 + self.open_buckets * 16 + 4;
        let log = 8 + 4;
        bucket_files + store_list + log
    }
}

/// A model of the open buckets of a store: what the store holds after these
/// keys were put in this order and it was closed.
///
/// One open bucket owns every key at first. A key goes to the bucket that
/// owns it. A full bucket becomes a file and is empty again. While there
/// are fewer open buckets than the limit, its range is then split: the
/// upper half starts at the median of its keys, or at the next key above
/// the median when the median is the lowest key, and it is not split when
/// all its keys are equal. Close makes a file of every open bucket that
/// holds a key.
fn model(keys: &[u64], bucket_capacity: usize) -> Expected {
    let max_open_buckets = Options::default().max_open_buckets;
    // The lowest key each open bucket owns, and the keys it holds. A bucket
    // owns the keys up to the lowest key of the next one.
    let mut open: Vec<(u64, Vec<u64>)> = vec![(0, Vec::new())];
    let mut bucket_files = 0;
    for &key in keys {
        let at = open.iter().rposition(|(low, _)| *low <= key).expect("0");
        open[at].1.push(key);
        if open[at].1.len() < bucket_capacity {
            continue;
        }
        bucket_files += 1;
        let mut held = std::mem::take(&mut open[at].1);
        if open.len() == max_open_buckets {
            continue;
        }
        held.sort_unstable();
        let median = held[held.len() / 2];
        let start = if median > held[0] {
            Some(median)
        } else {
            held.iter().copied().find(|&key| key > held[0])
        };
        if let Some(start) = start {
            open.insert(at + 1, (start, Vec::new()));
        }
    }
    bucket_files += open.iter().filter(|(_, held)| !held.is_empty()).count() as u64;
    Expected {
        bucket_files,
        open_buckets: open.len() as u64,
    }
}

/// The keys of the closed store in the folder, in the order they were put:
/// every entry of every bucket file, by its sequence number.
fn keys_in_arrival_order(folder: &Path) -> Vec<u64> {
    let mut entries: Vec<(u64, u64)> = Vec::new();
    for entry in fs::read_dir(folder).expect("read the folder") {
        let entry = entry.expect("a folder entry");
        if !entry.file_name().to_string_lossy().starts_with("bucket-") {
            continue;
        }
        let bucket = read_bucket_file(entry.path()).expect("read the bucket file");
        for entry in bucket.entries() {
            entries.push((entry.sequence(), entry.key()));
        }
    }
    entries.sort_unstable();
    for (position, (sequence, _)) in entries.iter().enumerate() {
        assert_eq!(*sequence, position as u64 + 1, "the sequence numbers");
    }
    entries.into_iter().map(|(_, key)| key).collect()
}

fn config(pattern: Pattern) -> Config {
    Config {
        keys: KEYS as usize,
        pattern,
        seed: 2026,
        bucket_capacity: BUCKET_CAPACITY as usize,
        lookups: LOOKUPS as usize,
        scans: SCANS as usize,
        scan_width: SCAN_WIDTH as usize,
        sync_writes: false,
    }
}

#[test]
fn a_small_run_of_each_pattern_reports_the_expected_counts() {
    assert_eq!(SEQUENTIAL_BUCKET_FILES, KEYS.div_ceil(BUCKET_CAPACITY));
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
        // Without the option no put forces the log to disk.
        assert_eq!(report.log_forced_to_disk, 0, "{pattern}");

        // The bucket files and the open buckets, worked out from the keys
        // in the order they were put.
        let keys = keys_in_arrival_order(&path);
        assert_eq!(keys.len() as u64, KEYS, "{pattern}");
        let expected = model(&keys, BUCKET_CAPACITY as usize);
        if pattern == Pattern::Sequential {
            assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
            // 15 full buckets, each of which split a range.
            let sequential = Expected {
                bucket_files: SEQUENTIAL_BUCKET_FILES,
                open_buckets: 16,
            };
            assert_eq!(expected, sequential);
        } else {
            // Keys that do not ascend go to several open buckets, and close
            // writes each one that holds a key: no fewer files than 1,000
            // keys need, and at most one for each of the 16 open buckets
            // beside the full ones.
            assert!(expected.bucket_files >= KEYS.div_ceil(BUCKET_CAPACITY));
            assert!(expected.bucket_files <= KEYS / BUCKET_CAPACITY + 16);
        }
        assert_eq!(report.bucket_files, expected.bucket_files, "{pattern}");
        let bytes_on_disk = expected.bytes_on_disk(KEYS);
        assert_eq!(report.bytes_on_disk, bytes_on_disk, "{pattern}");

        // The bucket files read. After the reopen every key is in a bucket
        // file, so a lookup reads at least the file of its key, and a scan
        // at least one. Neither reads more files than there are.
        let files = report.bucket_files as f64;
        let per_lookup = report.files_read_per_lookup;
        let per_scan = report.files_read_per_scan;
        assert!((1.0..=files).contains(&per_lookup), "{pattern}");
        assert!((1.0..=files).contains(&per_scan), "{pattern}");
        // The averages are exact: a whole number of files, divided by the
        // number of lookups or of scans.
        let lookup_files = (per_lookup * LOOKUPS as f64).round();
        assert_eq!(per_lookup, lookup_files / LOOKUPS as f64, "{pattern}");
        let scan_files = (per_scan * SCANS as f64).round();
        assert_eq!(per_scan, scan_files / SCANS as f64, "{pattern}");
        if pattern == Pattern::Sequential {
            // No two files hold keys in the same range: a lookup reads the
            // one file of its key, and a scan of 10 keys next to each other
            // one file, or two when it goes from one file into the next.
            assert_eq!(per_lookup, 1.0);
            assert!(per_scan <= 2.0, "{per_scan}");
        }

        // The folder holds what the report says: the bucket files, the
        // store list, the log and the lock file.
        let names: Vec<String> = fs::read_dir(&path)
            .expect("read the folder")
            .map(|entry| entry.expect("a folder entry").file_name())
            .map(|name| name.to_string_lossy().into_owned())
            .collect();
        assert_eq!(names.len() as u64, report.bucket_files + 3, "{pattern}");
        assert!(names.iter().any(|name| name == "store-log"), "{pattern}");
        assert!(names.iter().any(|name| name == "lock"), "{pattern}");
        let buckets = names.iter().filter(|n| n.starts_with("bucket-")).count();
        assert_eq!(buckets as u64, report.bucket_files, "{pattern}");

        // The run left a closed store that holds every key once.
        let store = Store::open(&path).expect("open the store of the run");
        let everything = Interval::new(0, u64::MAX).expect("low <= high");
        let entries = store.scan(everything).expect("scan");
        assert_eq!(entries.len() as u64, KEYS, "{pattern}");
        assert_eq!(store.counts().bucket_files, report.bucket_files);
        store.close().expect("close");
    }
}

#[test]
fn a_small_run_with_sync_writes_forces_the_log_to_disk_once_for_every_key() {
    for pattern in [Pattern::Sequential, Pattern::Random, Pattern::Drifting] {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("store");
        let config = Config {
            sync_writes: true,
            ..config(pattern)
        };
        let report = run(&config, &path).expect("run");
        assert_eq!(report.config, config, "{pattern}");

        // The store forced its log to disk once for each of the 1,000 puts.
        // The two closes, the lookups and the scans are not counted.
        assert_eq!(report.log_forced_to_disk, KEYS, "{pattern}");
        assert_eq!(report.log_forced_to_disk, 1_000, "{pattern}");

        // The exact counts beside it, worked out as for a run without the
        // option.
        assert_eq!(report.keys_put, KEYS, "{pattern}");
        assert_eq!(report.lookups_found, LOOKUPS, "{pattern}");
        assert_eq!(report.scan_entries, SCANS * SCAN_WIDTH, "{pattern}");
        let keys = keys_in_arrival_order(&path);
        let expected = model(&keys, BUCKET_CAPACITY as usize);
        assert_eq!(report.bucket_files, expected.bucket_files, "{pattern}");
        if pattern == Pattern::Sequential {
            assert_eq!(report.bucket_files, SEQUENTIAL_BUCKET_FILES);
            assert_eq!(report.files_read_per_lookup, 1.0);
        }
        let bytes_on_disk = expected.bytes_on_disk(KEYS);
        assert_eq!(report.bytes_on_disk, bytes_on_disk, "{pattern}");

        // The option changes when a put is confirmed and nothing else: the
        // run without it has the same counts, and forces nothing.
        let plain_folder = tempfile::tempdir().expect("a temporary folder");
        let plain = run(&self::config(pattern), plain_folder.path()).expect("run");
        assert_eq!(plain.log_forced_to_disk, 0, "{pattern}");
        assert_eq!(plain.bucket_files, report.bucket_files, "{pattern}");
        assert_eq!(plain.bytes_on_disk, report.bytes_on_disk, "{pattern}");
        assert_eq!(plain.files_read_per_lookup, report.files_read_per_lookup);
        assert_eq!(plain.files_read_per_scan, report.files_read_per_scan);

        // The table shows the setting and the count.
        let table = report.to_string();
        let row = |measure: &str| {
            let line = table.lines().find(|line| line.contains(measure));
            let line = line.unwrap_or_else(|| panic!("no row {measure}"));
            line.split_whitespace().last().expect("a value").to_string()
        };
        assert_eq!(row("sync writes"), "on", "{pattern}");
        assert_eq!(row("log forced to disk"), "1000", "{pattern}");
        let plain_table = plain.to_string();
        assert!(plain_table.contains("sync writes                    off"));
        assert!(plain_table.contains("log forced to disk               0"));
    }
}

#[test]
fn the_same_configuration_reads_the_same_number_of_files() {
    for pattern in [Pattern::Sequential, Pattern::Random, Pattern::Drifting] {
        let counts_of = || {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let report = run(&config(pattern), folder.path()).expect("run");
            (
                report.bucket_files,
                report.bytes_on_disk,
                report.files_read_per_lookup,
                report.files_read_per_scan,
            )
        };
        assert_eq!(counts_of(), counts_of(), "{pattern}");
    }
}

#[test]
fn the_model_of_the_open_buckets_splits_at_the_median_up_to_the_limit() {
    let expected = |bucket_files, open_buckets| Expected {
        bucket_files,
        open_buckets,
    };
    assert_eq!(model(&[], 2), expected(0, 1));
    // One key: a bucket that close writes.
    assert_eq!(model(&[5], 2), expected(1, 1));
    // The bucket of 10 and 20 is split at 20: 5 and 30 go to two buckets.
    assert_eq!(model(&[10, 20, 5, 30], 2), expected(3, 2));
    // The same, and then 6 fills the lower bucket, which is split at 6.
    assert_eq!(model(&[10, 20, 5, 30, 6], 2), expected(3, 3));
    // Equal keys split nothing.
    assert_eq!(model(&[7, 7, 7, 7, 7], 2), expected(3, 1));
    // 40 ascending keys in buckets of 2: 20 full buckets, and no split
    // after the sixteenth open bucket.
    let ascending: Vec<u64> = (0..40).collect();
    assert_eq!(model(&ascending, 2), expected(20, 16));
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
        sync_writes: false,
    };
    let report = run(&config, folder.path()).expect("run");
    assert_eq!(report.keys_put, 30);
    assert_eq!(report.lookups_found, 0);
    // Each of the 5 scans covers all 30 keys.
    assert_eq!(report.scan_entries, 150);
    // 30 keys in buckets of 10: at most three buckets get full. The keys
    // drift, so they do not fill one bucket after the other, and the number
    // of files follows from the order they arrived in.
    let keys = keys_in_arrival_order(folder.path());
    let expected = model(&keys, 10);
    assert!((3..=6).contains(&expected.bucket_files));
    assert_eq!(report.bucket_files, expected.bucket_files);
    assert_eq!(report.bytes_on_disk, expected.bytes_on_disk(30));
    assert_eq!(report.files_read_per_lookup, 0.0);
}
