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
//!
//! The options of a run are checked too, each in a small run. With
//! `--deletes` the test reads the puts and the deletes back from the bucket
//! files and makes the lookups of the run again, with the generator of the
//! program written out here, so it knows how many of them looked for a
//! deleted key. With `--readers` a thread puts as many keys again beside
//! the lookups, after the reopen, and the model of the open buckets closes
//! the store between the two lists of keys as the run does. With
//! `--writers` the order the keys reach the store in depends on timing:
//! the counts that follow from it are worked out from the order this run
//! left in its bucket files, and the two counts of the log, which no file
//! keeps, are only held between their limits.
//!
//! The key type of a run is checked too: one run for each of the four key
//! types in each pattern. The keys of a pattern are numbers, and a rule
//! that keeps their order makes a key of each, so every `count` row of the
//! table but `bytes on disk` and `log bytes at close`, the two that count
//! the bytes of keys, must equal the row of the run of `u64` keys. These
//! runs are small: their log stays far below the limit of the store.
//!
//! The nearest searches are checked in runs of their own, made through the
//! function behind the command line of the program, with its exit code:
//! one for each pattern and each of the three key types that are numbers.
//! A search finds the keys it asks for, the files it reads do not depend on
//! the key type, and a run of text keys makes no search. The other runs of
//! this file make no nearest search, so their counts are those of the puts,
//! the lookups and the scans.

use std::collections::HashSet;
use std::fs;
use std::path::Path;

use pli_bench::{run, Config, Pattern};
use pli_engine::read_bucket_file;
use pli_local::{Interval, KeyType, Options, Store};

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
    /// A bucket file is a header of 21 bytes, 25 bytes and the value for
    /// every entry, which is a put, and a checksum of 4 bytes. The store list is a header
    /// of 37 bytes, 24 bytes for every bucket file, 8 bytes for the number
    /// of open buckets, 8 bytes for the start of each but the first, and a
    /// checksum of 4 bytes. The log is empty after the close, which is a
    /// save point: the 13 bytes of its header, a marker of 8 bytes, a
    /// version of 4 and a key type of 1.
    fn bytes_on_disk(&self, keys: u64) -> u64 {
        self.bytes_on_disk_with_deletes(keys, 0)
    }

    /// The same for a run that also deleted this many keys. A delete is an
    /// entry of 17 bytes in a bucket file: it has no value and no length
    /// of one.
    fn bytes_on_disk_with_deletes(&self, keys: u64, deletes: u64) -> u64 {
        let bucket_files = self.bucket_files * (21 + 4) + keys * (25 + 8) + deletes * 17;
        let store_list = 37 + self.bucket_files * 24 + 8 + (self.open_buckets - 1) * 8 + 4;
        let log = 8 + 4 + 1;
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
    model_of_sessions(&[keys], bucket_capacity)
}

/// The same model for a store that was closed and opened again between
/// these lists of keys, and closed after the last. A close makes a file of
/// every open bucket that holds a key and splits nothing, and the store
/// that is opened again has the same open buckets, all empty. A delete is
/// an entry like a put, so its key is in the list like any other.
fn model_of_sessions(sessions: &[&[u64]], bucket_capacity: usize) -> Expected {
    let max_open_buckets = Options::default().max_open_buckets;
    // The lowest key each open bucket owns, and the keys it holds. A bucket
    // owns the keys up to the lowest key of the next one.
    let mut open: Vec<(u64, Vec<u64>)> = vec![(0, Vec::new())];
    let mut bucket_files = 0;
    for keys in sessions {
        for &key in *keys {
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
        // The close.
        for (_, held) in &mut open {
            if !held.is_empty() {
                bucket_files += 1;
                held.clear();
            }
        }
    }
    Expected {
        bucket_files,
        open_buckets: open.len() as u64,
    }
}

/// The keys of the closed store in the folder, in the order they were put:
/// every entry of every bucket file, by its sequence number.
fn keys_in_arrival_order(folder: &Path) -> Vec<u64> {
    let entries = entries_in_arrival_order(folder);
    entries.into_iter().map(|(key, _)| key).collect()
}

/// The entries of the closed store in the folder, in the order they were
/// written: the key of each, and whether it is a delete.
fn entries_in_arrival_order(folder: &Path) -> Vec<(u64, bool)> {
    let mut entries: Vec<(u64, u64, bool)> = Vec::new();
    for entry in fs::read_dir(folder).expect("read the folder") {
        let entry = entry.expect("a folder entry");
        if !entry.file_name().to_string_lossy().starts_with("bucket-") {
            continue;
        }
        let bucket = read_bucket_file(entry.path()).expect("read the bucket file");
        for entry in bucket.entries() {
            entries.push((entry.sequence(), *entry.key(), entry.is_delete()));
        }
    }
    entries.sort_unstable();
    for (position, (sequence, _, _)) in entries.iter().enumerate() {
        assert_eq!(*sequence, position as u64 + 1, "the sequence numbers");
    }
    let entries = entries.into_iter();
    entries.map(|(_, key, delete)| (key, delete)).collect()
}

/// The generator of the random numbers of the performance program,
/// SplitMix64, written out again here so that the test can make the
/// lookups of a run again without asking the program.
struct SplitMix64(u64);

impl SplitMix64 {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (mixed ^ (mixed >> 31)) % bound
    }
}

/// How many of the lookups of a run look for one of the keys in `gone`.
/// `put` holds the keys of the run in the order of its pattern. The
/// generator of the lookups starts from the seed with every bit turned
/// over, and each lookup takes the key at the place of the next number
/// below the number of keys.
fn lookups_of_keys_in(put: &[u64], gone: &HashSet<u64>, seed: u64) -> u64 {
    let mut rng = SplitMix64(!seed);
    (0..LOOKUPS)
        .filter(|_| gone.contains(&put[rng.below(put.len() as u64) as usize]))
        .count() as u64
}

/// The value of a row of the table, and the kind of the row.
fn row(table: &str, measure: &str) -> (String, String) {
    let line = table.lines().find(|line| line.contains(measure));
    let line = line.unwrap_or_else(|| panic!("no row {measure}"));
    let value = line.split_whitespace().last().expect("a value");
    (line[..10].trim_end().to_string(), value.to_string())
}

/// A row of the kind `count` with this value.
fn count(value: u64) -> (String, String) {
    ("count".to_string(), value.to_string())
}

/// The keys the closed store in the folder holds, in key order, each with
/// the key as its value.
fn keys_of_the_store(folder: &Path) -> Vec<u64> {
    let store = Store::open(folder).expect("open the store of the run");
    let everything = Interval::new(0, u64::MAX).expect("low <= high");
    let entries = store.scan(everything).expect("scan");
    for (key, value) in &entries {
        assert_eq!(value, &key.to_le_bytes());
    }
    store.close().expect("close");
    entries.into_iter().map(|(key, _)| key).collect()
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
        deletes: 0,
        writers: 1,
        readers: 0,
        key_type: KeyType::U64,
        // The nearest searches have a test of their own, the last one.
        nearest: Some(0),
        nearest_k: 10,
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
        // One thread put the keys: one write to the log for every key.
        assert_eq!(report.log_written_to, KEYS, "{pattern}");
        // Nothing was deleted, and nothing was written after the reopen:
        // the log is its header of 13 bytes before the last close. The
        // store was closed before the reopen, which recovered nothing.
        assert_eq!(report.keys_deleted, 0, "{pattern}");
        assert_eq!(report.lookups_not_found, 0, "{pattern}");
        assert_eq!(report.log_bytes_before_close, 13, "{pattern}");
        assert_eq!(report.entries_recovered, 0, "{pattern}");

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
        // Each forcing follows one write to the log.
        assert_eq!(report.log_written_to, KEYS, "{pattern}");
        assert_eq!(report.log_bytes_before_close, 13, "{pattern}");
        assert_eq!(report.entries_recovered, 0, "{pattern}");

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
        assert!(plain_table.contains("sync writes                      off"));
        assert!(plain_table.contains("log forced to disk                 0"));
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
        deletes: 0,
        writers: 1,
        readers: 0,
        key_type: KeyType::U64,
        nearest: Some(0),
        nearest_k: 10,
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

const DELETES: u64 = 300;

#[test]
fn a_small_run_with_deletes_counts_the_lookups_found_and_not_found() {
    for pattern in [Pattern::Sequential, Pattern::Random, Pattern::Drifting] {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("store");
        let config = Config {
            deletes: DELETES as usize,
            ..config(pattern)
        };
        let report = run(&config, &path).expect("run");
        assert_eq!(report.config, config, "{pattern}");

        // What the run wrote, read back from the bucket files: the 1,000
        // puts, and then the 300 deletes, each of a key that was put and
        // of no key twice.
        let entries = entries_in_arrival_order(&path);
        assert_eq!(entries.len() as u64, KEYS + DELETES, "{pattern}");
        let (puts, deletes) = entries.split_at(KEYS as usize);
        assert!(puts.iter().all(|(_, delete)| !delete), "{pattern}");
        assert!(deletes.iter().all(|(_, delete)| *delete), "{pattern}");
        let put: Vec<u64> = puts.iter().map(|(key, _)| *key).collect();
        let gone: HashSet<u64> = deletes.iter().map(|(key, _)| *key).collect();
        assert_eq!(gone.len() as u64, DELETES, "{pattern}");
        assert!(gone.iter().all(|key| put.contains(key)), "{pattern}");
        // Chosen from the seed, and not the first keys that were put.
        let first: HashSet<u64> = put[..DELETES as usize].iter().copied().collect();
        assert_ne!(gone, first, "{pattern}");

        assert_eq!(report.keys_put, KEYS, "{pattern}");
        assert_eq!(report.keys_deleted, DELETES, "{pattern}");
        // A lookup of a deleted key finds nothing, every other one finds
        // its key: the lookups of the run, made again here.
        let not_found = lookups_of_keys_in(&put, &gone, config.seed);
        assert!(not_found > 0 && not_found < LOOKUPS, "{pattern}");
        assert_eq!(report.lookups_not_found, not_found, "{pattern}");
        assert_eq!(report.lookups_found, LOOKUPS - not_found, "{pattern}");
        // A scan covers 10 of the 700 keys that are left.
        assert_eq!(report.scan_entries, SCANS * SCAN_WIDTH, "{pattern}");

        // A delete is an entry like a put: it fills buckets, and it is 17
        // bytes of a bucket file.
        let arrived: Vec<u64> = entries.iter().map(|(key, _)| *key).collect();
        let expected = model(&arrived, BUCKET_CAPACITY as usize);
        assert!(expected.bucket_files >= (KEYS + DELETES).div_ceil(BUCKET_CAPACITY));
        assert_eq!(report.bucket_files, expected.bucket_files, "{pattern}");
        let bytes_on_disk = expected.bytes_on_disk_with_deletes(KEYS, DELETES);
        assert_eq!(report.bytes_on_disk, bytes_on_disk, "{pattern}");

        // One write to the log for every put and for every delete, none of
        // them forced. Nothing was written after the reopen.
        assert_eq!(report.log_written_to, KEYS + DELETES, "{pattern}");
        assert_eq!(report.log_forced_to_disk, 0, "{pattern}");
        assert_eq!(report.log_bytes_before_close, 13, "{pattern}");
        assert_eq!(report.entries_recovered, 0, "{pattern}");

        // The files read are whole numbers of files, and at least one for
        // each lookup: also a deleted key has the file of its put.
        let per_lookup = report.files_read_per_lookup;
        let lookup_files = (per_lookup * LOOKUPS as f64).round();
        assert_eq!(per_lookup, lookup_files / LOOKUPS as f64, "{pattern}");
        assert!(per_lookup >= 1.0, "{pattern}");

        // The run left a closed store with the keys that were not deleted.
        let mut left: Vec<u64> = put.iter().copied().filter(|k| !gone.contains(k)).collect();
        left.sort_unstable();
        assert_eq!(left.len() as u64, KEYS - DELETES);
        assert_eq!(keys_of_the_store(&path), left, "{pattern}");

        // The table shows the setting and the counts, all of them exact.
        let table = report.to_string();
        assert_eq!(row(&table, "deletes ").1, "300", "{pattern}");
        assert_eq!(row(&table, "keys deleted"), count(DELETES));
        assert_eq!(row(&table, "lookups found"), count(LOOKUPS - not_found));
        assert_eq!(row(&table, "lookups not found"), count(not_found));
        assert_eq!(row(&table, "log written to"), count(KEYS + DELETES));
        assert!(!table.contains("by timing"), "{pattern}");
    }
}

#[test]
fn a_small_run_with_four_writers_puts_every_key_once() {
    for pattern in [Pattern::Sequential, Pattern::Random, Pattern::Drifting] {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("store");
        let config = Config {
            writers: 4,
            ..config(pattern)
        };
        let report = run(&config, &path).expect("run");
        assert_eq!(report.config, config, "{pattern}");

        // The counts that do not depend on the order of the puts are those
        // of the run with one writer.
        assert_eq!(report.keys_put, KEYS, "{pattern}");
        assert_eq!(report.keys_deleted, 0, "{pattern}");
        assert_eq!(report.lookups_found, LOOKUPS, "{pattern}");
        assert_eq!(report.lookups_not_found, 0, "{pattern}");
        assert_eq!(report.scan_entries, SCANS * SCAN_WIDTH, "{pattern}");
        assert_eq!(report.log_bytes_before_close, 13, "{pattern}");
        assert_eq!(report.entries_recovered, 0, "{pattern}");

        // Every key was put once: the store holds the keys of the run with
        // one writer.
        let one_folder = tempfile::tempdir().expect("a temporary folder");
        run(&self::config(pattern), one_folder.path()).expect("run");
        let keys = keys_of_the_store(&path);
        assert_eq!(keys.len() as u64, KEYS, "{pattern}");
        assert_eq!(keys, keys_of_the_store(one_folder.path()), "{pattern}");

        // The bucket files follow from the order the keys reached the
        // store in, which depends on timing. The order of this run is in
        // its files, and the model gives the files and the bytes for it.
        let arrived = keys_in_arrival_order(&path);
        assert_eq!(arrived.len() as u64, KEYS, "{pattern}");
        let expected = model(&arrived, BUCKET_CAPACITY as usize);
        assert_eq!(report.bucket_files, expected.bucket_files, "{pattern}");
        let bytes_on_disk = expected.bytes_on_disk(KEYS);
        assert_eq!(report.bytes_on_disk, bytes_on_disk, "{pattern}");
        let files = report.bucket_files as f64;
        assert!((1.0..=files).contains(&report.files_read_per_lookup));
        assert!((1.0..=files).contains(&report.files_read_per_scan));

        // The log: puts that waited together went into it as one write, so
        // it was written to at least once and at most once for each key.
        assert!((1..=KEYS).contains(&report.log_written_to), "{pattern}");
        assert_eq!(report.log_forced_to_disk, 0, "{pattern}");

        // The table marks the counts that depend on timing, and no other.
        let table = report.to_string();
        assert_eq!(row(&table, "writer threads").1, "4", "{pattern}");
        assert_eq!(row(&table, "keys put"), count(KEYS));
        assert_eq!(row(&table, "lookups found"), count(LOOKUPS));
        assert_eq!(row(&table, "scan entries"), count(SCANS * SCAN_WIDTH));
        let marked: Vec<&str> = table
            .lines()
            .filter(|line| line.starts_with("by timing"))
            .map(|line| line[12..32].trim_end())
            .collect();
        let depend_on_timing = [
            "bucket files",
            "bytes on disk",
            "files per lookup",
            "files per scan",
            "log written to",
            "log forced to disk",
            "files per nearest",
        ];
        assert_eq!(marked, depend_on_timing, "{pattern}");
    }
}

#[test]
fn a_small_run_with_four_readers_finds_every_key_beside_a_writing_thread() {
    for pattern in [Pattern::Sequential, Pattern::Random, Pattern::Drifting] {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("store");
        let config = Config {
            readers: 4,
            ..config(pattern)
        };
        let report = run(&config, &path).expect("run");
        assert_eq!(report.config, config, "{pattern}");

        // Beside the lookups one thread put 1,000 more keys: the keys of
        // the run again, each moved up by one more than the highest key.
        assert_eq!(report.keys_put, 2 * KEYS, "{pattern}");
        let arrived = keys_in_arrival_order(&path);
        assert_eq!(arrived.len() as u64, 2 * KEYS, "{pattern}");
        let (before, beside) = arrived.split_at(KEYS as usize);
        let up = before.iter().max().expect("a key") + 1;
        let moved: Vec<u64> = before.iter().map(|key| key + up).collect();
        assert_eq!(beside, moved, "{pattern}");

        // Every lookup is of a key from before, and finds it whatever the
        // thread beside it had put by then.
        assert_eq!(report.lookups_found, LOOKUPS, "{pattern}");
        assert_eq!(report.lookups_not_found, 0, "{pattern}");
        assert_eq!(report.keys_deleted, 0, "{pattern}");
        // A scan covers 10 of the 2,000 keys the store holds by then.
        assert_eq!(report.scan_entries, SCANS * SCAN_WIDTH, "{pattern}");

        // The store was closed between the two lists of keys.
        let expected = model_of_sessions(&[before, beside], BUCKET_CAPACITY as usize);
        assert_eq!(report.bucket_files, expected.bucket_files, "{pattern}");
        let bytes_on_disk = expected.bytes_on_disk(2 * KEYS);
        assert_eq!(report.bytes_on_disk, bytes_on_disk, "{pattern}");

        // The new keys are above every key from before, and so is every
        // file that holds them: a lookup reads the files it reads in the
        // run without readers, however far the writing thread has come.
        let plain_folder = tempfile::tempdir().expect("a temporary folder");
        let plain = run(&self::config(pattern), plain_folder.path()).expect("run");
        assert_eq!(report.files_read_per_lookup, plain.files_read_per_lookup);
        if pattern == Pattern::Sequential {
            assert_eq!(report.files_read_per_lookup, 1.0);
        }

        // One thread wrote before the reopen and one after it: one write
        // to the log for every key. The 1,000 puts after the reopen are in
        // the log before the last close: a record is 8 bytes of length and
        // checksum, 17 of kind, key and sequence number, and the value of
        // 8, behind the header of 13.
        assert_eq!(report.log_written_to, 2 * KEYS, "{pattern}");
        assert_eq!(report.log_forced_to_disk, 0, "{pattern}");
        let log_bytes = 13 + KEYS * (8 + 17 + 8);
        assert_eq!(report.log_bytes_before_close, log_bytes, "{pattern}");
        assert_eq!(report.entries_recovered, 0, "{pattern}");

        // The run left a closed store that holds every key once.
        let mut all = arrived.clone();
        all.sort_unstable();
        assert_eq!(keys_of_the_store(&path), all, "{pattern}");

        // The table: every count is exact, with any number of readers.
        let table = report.to_string();
        assert_eq!(row(&table, "reader threads").1, "4", "{pattern}");
        assert_eq!(row(&table, "keys put"), count(2 * KEYS));
        assert_eq!(row(&table, "lookups found"), count(LOOKUPS));
        assert_eq!(row(&table, "log written to"), count(2 * KEYS));
        assert_eq!(row(&table, "log bytes at close"), count(33_013));
        assert_eq!(row(&table, "entries recovered"), count(0));
        assert!(!table.contains("by timing"), "{pattern}");

        // Another number of readers gives the same counts.
        let one_folder = tempfile::tempdir().expect("a temporary folder");
        let one = Config {
            readers: 1,
            ..config
        };
        let one = run(&one, one_folder.path()).expect("run");
        assert_eq!(one.bucket_files, report.bucket_files, "{pattern}");
        assert_eq!(one.bytes_on_disk, report.bytes_on_disk, "{pattern}");
        assert_eq!(one.files_read_per_lookup, report.files_read_per_lookup);
        assert_eq!(one.files_read_per_scan, report.files_read_per_scan);
        assert_eq!(one.log_bytes_before_close, report.log_bytes_before_close);
    }
}

#[test]
fn a_small_run_with_writers_deletes_and_sync_writes_together_works() {
    for pattern in [Pattern::Sequential, Pattern::Random, Pattern::Drifting] {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("store");
        let config = Config {
            writers: 4,
            deletes: DELETES as usize,
            sync_writes: true,
            ..config(pattern)
        };
        let report = run(&config, &path).expect("run");
        assert_eq!(report.config, config, "{pattern}");
        assert_eq!(report.keys_put, KEYS, "{pattern}");
        assert_eq!(report.keys_deleted, DELETES, "{pattern}");
        assert_eq!(report.scan_entries, SCANS * SCAN_WIDTH, "{pattern}");

        // The deletes do not depend on the writers: they are those of the
        // run with one writer, and so are the lookups that find nothing.
        let entries = entries_in_arrival_order(&path);
        assert_eq!(entries.len() as u64, KEYS + DELETES, "{pattern}");
        let (puts, deletes) = entries.split_at(KEYS as usize);
        assert!(puts.iter().all(|(_, delete)| !delete), "{pattern}");
        assert!(deletes.iter().all(|(_, delete)| *delete), "{pattern}");
        let gone: HashSet<u64> = deletes.iter().map(|(key, _)| *key).collect();
        let one_folder = tempfile::tempdir().expect("a temporary folder");
        let one = Config {
            writers: 1,
            ..config
        };
        let one = run(&one, one_folder.path()).expect("run");
        let one_entries = entries_in_arrival_order(one_folder.path());
        assert_eq!(one_entries[KEYS as usize..], *deletes, "{pattern}");
        // The lookups, made again from the keys in the order of the
        // pattern, which is the order one writer put them in.
        let in_order: Vec<u64> = one_entries.iter().map(|(key, _)| *key).collect();
        let in_order = &in_order[..KEYS as usize];
        let not_found = lookups_of_keys_in(in_order, &gone, config.seed);
        assert_eq!(report.lookups_not_found, not_found, "{pattern}");
        assert_eq!(report.lookups_found, LOOKUPS - not_found, "{pattern}");
        assert_eq!(one.lookups_not_found, not_found, "{pattern}");

        // The bucket files and the bytes, from the order of this run.
        let arrived: Vec<u64> = entries.iter().map(|(key, _)| *key).collect();
        let expected = model(&arrived, BUCKET_CAPACITY as usize);
        assert_eq!(report.bucket_files, expected.bucket_files, "{pattern}");
        let bytes_on_disk = expected.bytes_on_disk_with_deletes(KEYS, DELETES);
        assert_eq!(report.bytes_on_disk, bytes_on_disk, "{pattern}");

        // The log. One thread deleted: one write for each delete. The puts
        // of the four writers shared writes when they waited together: at
        // least one write, at most one for each key. Every write to the
        // log was forced to disk once. With one writer both counts are
        // exact.
        let writes = DELETES + 1..=DELETES + KEYS;
        assert!(writes.contains(&report.log_written_to), "{pattern}");
        assert_eq!(report.log_forced_to_disk, report.log_written_to);
        assert_eq!(one.log_written_to, KEYS + DELETES, "{pattern}");
        assert_eq!(one.log_forced_to_disk, KEYS + DELETES, "{pattern}");
        assert_eq!(report.log_bytes_before_close, 13, "{pattern}");
        assert_eq!(report.entries_recovered, 0, "{pattern}");

        // Both runs left the same keys.
        let left = keys_of_the_store(&path);
        assert_eq!(left.len() as u64, KEYS - DELETES, "{pattern}");
        assert_eq!(left, keys_of_the_store(one_folder.path()), "{pattern}");

        let table = report.to_string();
        assert_eq!(row(&table, "sync writes").1, "on", "{pattern}");
        assert_eq!(row(&table, "lookups not found"), count(not_found));
        assert_eq!(row(&table, "log written to").0, "by timing");
        assert_eq!(row(&table, "log forced to disk").0, "by timing");
        let one_table = one.to_string();
        assert_eq!(row(&one_table, "log written to"), count(KEYS + DELETES));
        assert_eq!(row(&one_table, "log forced to disk"), count(1_300));
    }
}

#[test]
fn the_model_of_the_open_buckets_closes_the_store_between_two_lists() {
    let expected = |bucket_files, open_buckets| Expected {
        bucket_files,
        open_buckets,
    };
    // One list is the model of one store.
    assert_eq!(
        model_of_sessions(&[&[10, 20, 5, 30]], 2),
        model(&[10, 20, 5, 30], 2)
    );
    // 10 is written by the close, so 20 and 30 fill a bucket of their own:
    // three files, where one store had two full buckets and nothing left.
    assert_eq!(model(&[10, 20, 30, 40], 2), expected(2, 3));
    assert_eq!(
        model_of_sessions(&[&[10], &[20, 30, 40]], 2),
        expected(3, 2)
    );
    // A close with nothing in memory writes nothing.
    assert_eq!(model_of_sessions(&[&[10, 20], &[]], 2), expected(1, 2));
    assert_eq!(model_of_sessions(&[&[], &[]], 2), expected(0, 1));
}

/// The rows of the kind `count` of a table, each as its line.
fn count_rows(table: &str) -> Vec<&str> {
    table
        .lines()
        .filter(|line| line.starts_with("count "))
        .collect()
}

#[test]
fn a_small_run_counts_the_same_for_each_key_type_in_each_pattern() {
    for pattern in [Pattern::Sequential, Pattern::Random, Pattern::Drifting] {
        // The run of u64 keys, which the other three are held against.
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("store");
        let of_u64 = run(&config(pattern), &path).expect("run");
        let u64_table = of_u64.to_string();
        let u64_rows = count_rows(&u64_table);
        // Fifteen counts with one writer thread, none of them by timing.
        assert_eq!(u64_rows.len(), 15, "{u64_table}");
        assert!(!u64_table.contains("by timing"), "{u64_table}");
        assert_eq!(row(&u64_table, "keys put"), count(KEYS), "{pattern}");
        let expected = model(&keys_in_arrival_order(&path), BUCKET_CAPACITY as usize);
        let u64_bytes = expected.bytes_on_disk(KEYS);
        assert_eq!(row(&u64_table, "bytes on disk"), count(u64_bytes));

        for key_type in [KeyType::U64, KeyType::I64, KeyType::Float, KeyType::Text] {
            let name = key_type.name();
            let folder = tempfile::tempdir().expect("a temporary folder");
            let path = folder.path().join("store");
            let config = Config {
                key_type,
                ..config(pattern)
            };
            let report = run(&config, &path).expect("run");
            assert_eq!(report.config, config, "{pattern} {name}");
            let table = report.to_string();

            // The row of the key type is there, once.
            let named: Vec<&str> = table
                .lines()
                .filter(|line| line.contains("key type"))
                .collect();
            assert_eq!(named.len(), 1, "{table}");
            let setting = ("setting".to_string(), name.to_string());
            assert_eq!(row(&table, "key type"), setting, "{pattern}");

            // Every count but `bytes on disk` is that of the u64 run, `log
            // bytes at close` too: this run has no reader threads, so its
            // log holds only the header at the close, for every key type.
            let rows = count_rows(&table);
            assert_eq!(rows.len(), u64_rows.len(), "{pattern} {name}");
            let on_disk = |row: &str| row.contains("bytes on disk");
            assert_eq!(rows.iter().filter(|row| on_disk(row)).count(), 1);
            for (of_type, of_u64) in rows.iter().zip(&u64_rows) {
                if !on_disk(of_type) {
                    assert_eq!(of_type, of_u64, "{pattern} {name}");
                }
            }
            assert_eq!(row(&table, "log bytes at close"), count(13), "{name}");

            let (kind, bytes) = row(&table, "bytes on disk");
            assert_eq!(kind, "count", "{pattern} {name}");
            let bytes: u64 = bytes.parse().expect("a number");
            if key_type == KeyType::Text {
                // A text key is 4 bytes of length and 20 digits, 16 bytes
                // more than a number key. A key is in the entry of every
                // key in a bucket file, twice in the store list for every
                // bucket file, as the lowest and the highest key of the
                // file, and once for the start of every open bucket but
                // the first.
                assert!(bytes > u64_bytes, "{pattern}");
                let more = KEYS + 2 * expected.bucket_files + expected.open_buckets - 1;
                assert_eq!(bytes, u64_bytes + 16 * more, "{pattern}");
            } else {
                assert_eq!(bytes, u64_bytes, "{pattern} {name}");
            }

            // The store the run left is of the key type, and the bytes of
            // its files are the bytes the report gives.
            let found = pli_local::key_type(&path).expect("the key type of the store");
            assert_eq!(found, key_type, "{pattern}");
            let on_disk: u64 = fs::read_dir(&path)
                .expect("read the folder")
                .map(|entry| entry.expect("an entry").metadata().expect("metadata").len())
                .sum();
            assert_eq!(bytes, on_disk, "{pattern} {name}");

            // The log before the last close holds keys only when a thread
            // put keys beside the lookups, so that row is compared in a
            // run with reader threads: 1,000 records behind the header of
            // 13 bytes, each of 33 bytes with a number key and of 16 more
            // with a text key.
            let with_readers = |key_type| {
                let folder = tempfile::tempdir().expect("a temporary folder");
                let config = Config {
                    readers: 2,
                    key_type,
                    ..self::config(pattern)
                };
                run(&config, folder.path()).expect("run").to_string()
            };
            let u64_table = with_readers(KeyType::U64);
            let u64_rows = count_rows(&u64_table);
            let u64_log_bytes = 13 + KEYS * 33;
            assert_eq!(row(&u64_table, "log bytes at close"), count(u64_log_bytes));
            let table = with_readers(key_type);
            let rows = count_rows(&table);
            assert_eq!(rows.len(), u64_rows.len(), "{pattern} {name}");
            // With reader threads the log holds keys at the close, so here
            // both rows that count bytes are left out and held to their
            // own numbers.
            let counts_bytes =
                |row: &str| row.contains("bytes on disk") || row.contains("log bytes at close");
            assert_eq!(rows.iter().filter(|row| counts_bytes(row)).count(), 2);
            for (of_type, of_u64) in rows.iter().zip(&u64_rows) {
                if !counts_bytes(of_type) {
                    assert_eq!(of_type, of_u64, "{pattern} {name}");
                }
            }
            let (kind, log_bytes) = row(&table, "log bytes at close");
            assert_eq!(kind, "count", "{pattern} {name}");
            let log_bytes: u64 = log_bytes.parse().expect("a number");
            if key_type == KeyType::Text {
                assert!(log_bytes > u64_log_bytes, "{pattern}");
                assert_eq!(log_bytes, u64_log_bytes + 16 * KEYS, "{pattern}");
            } else {
                assert_eq!(log_bytes, u64_log_bytes, "{pattern} {name}");
            }
        }
    }
}

const NEAREST: u64 = 30;
const NEAREST_K: u64 = 7;

/// Runs the program `pli-bench` with these arguments, through the function
/// its `main` calls, and returns its exit code, what it printed and what it
/// wrote to the error output.
fn program(arguments: &[&str]) -> (u8, String, String) {
    let arguments: Vec<String> = arguments.iter().map(|text| text.to_string()).collect();
    let (mut output, mut error_output) = (Vec::new(), Vec::new());
    let code = pli_bench::program(&arguments, &mut output, &mut error_output);
    let text = |bytes| String::from_utf8(bytes).expect("text");
    (code, text(output), text(error_output))
}

/// The value of the row of the table with exactly this measure, and the
/// kind of the row.
fn row_named(table: &str, measure: &str) -> (String, String) {
    let found: Vec<(String, String)> = table
        .lines()
        .filter(|line| line.len() > 32 && line[12..32].trim_end() == measure)
        .map(|line| {
            let value = line.split_whitespace().last().expect("a value");
            (line[..10].trim_end().to_string(), value.to_string())
        })
        .collect();
    assert_eq!(found.len(), 1, "the row {measure} once:\n{table}");
    found[0].clone()
}

#[test]
fn a_small_run_of_each_pattern_and_number_key_type_runs_the_nearest_searches() {
    let (keys, capacity) = (KEYS.to_string(), BUCKET_CAPACITY.to_string());
    let (lookups, scans) = (LOOKUPS.to_string(), SCANS.to_string());
    let (width, searches, k) = (
        SCAN_WIDTH.to_string(),
        NEAREST.to_string(),
        NEAREST_K.to_string(),
    );
    let setting = |value: u64| ("setting".to_string(), value.to_string());
    for pattern in ["sequential", "random", "drifting"] {
        // The table of a run with these options more, on a folder of its
        // own, which ended with exit code 0.
        let table_of = |more: &[&str]| {
            let folder = tempfile::tempdir().expect("a temporary folder");
            let path = folder.path().join("store");
            let path = path.to_str().expect("a folder name that is text");
            let small = [
                "--pattern",
                pattern,
                "--keys",
                &keys,
                "--seed",
                "2026",
                "--bucket-capacity",
                &capacity,
                "--lookups",
                &lookups,
                "--scans",
                &scans,
                "--scan-width",
                &width,
                "--folder",
                path,
            ];
            let (code, table, error_output) = program(&[&small[..], more].concat());
            assert_eq!(code, 0, "{pattern} {more:?}: {error_output}");
            assert_eq!(error_output, "", "{pattern} {more:?}");
            table
        };

        // The files one search reads, for each of the three key types.
        let mut files_per_nearest = Vec::new();
        for name in ["u64", "i64", "float"] {
            let table = table_of(&[
                "--key-type",
                name,
                "--nearest",
                &searches,
                "--nearest-k",
                &k,
            ]);
            assert_eq!(row_named(&table, "pattern").1, pattern);
            assert_eq!(row_named(&table, "key type").1, name, "{pattern}");
            assert_eq!(row_named(&table, "nearest searches"), setting(NEAREST));
            assert_eq!(row_named(&table, "nearest k"), setting(NEAREST_K));
            // Every search finds the keys it asks for: the store holds
            // far more of them.
            let found = count(NEAREST * NEAREST_K);
            assert_eq!(row_named(&table, "nearest keys found"), found, "{name}");
            let (kind, files) = row_named(&table, "files per nearest");
            assert_eq!(kind, "count", "{pattern} {name}");
            // In the form of `files per scan`: three places.
            assert_eq!(files.split('.').nth(1).map(str::len), Some(3), "{files}");
            let read: f64 = files.parse().expect("a number");
            let (kind, bucket_files) = row_named(&table, "bucket files");
            assert_eq!(kind, "count", "{pattern} {name}");
            let bucket_files: u64 = bucket_files.parse().expect("a number");
            // A search that finds keys read at least one file: after the
            // reopen every key is in a bucket file.
            assert!(read >= 1.0, "{pattern} {name}: {read}");
            assert!(read <= bucket_files as f64, "{pattern} {name}: {read}");
            if pattern == "sequential" {
                // The files hold keys next to each other, so the 7 nearest
                // keys are in the file of the key, or in it and a file
                // beside it: far below the 16 files of the store.
                assert_eq!(bucket_files, SEQUENTIAL_BUCKET_FILES, "{name}");
                assert!(read <= 2.0, "{name}: {read}");
                assert!(read < bucket_files as f64, "{name}: {read}");
            }
            let (kind, time) = row_named(&table, "average nearest (us)");
            assert_eq!(kind, "timing", "{pattern} {name}");
            assert!(time.parse::<f64>().expect("a number") >= 0.0, "{time}");
            files_per_nearest.push(files);

            // Without the two options: 100 searches for 10 keys each.
            let table = table_of(&["--key-type", name]);
            assert_eq!(row_named(&table, "nearest searches"), setting(100));
            assert_eq!(row_named(&table, "nearest k"), setting(10));
            assert_eq!(row_named(&table, "nearest keys found"), count(1_000));
        }
        // The same files are read whatever the key type.
        assert_eq!(files_per_nearest[1], files_per_nearest[0], "{pattern}");
        assert_eq!(files_per_nearest[2], files_per_nearest[0], "{pattern}");

        // The same options make the same searches.
        let again = table_of(&["--nearest", &searches, "--nearest-k", &k]);
        let files = row_named(&again, "files per nearest").1;
        assert_eq!(files, files_per_nearest[0], "{pattern}");

        // A run of text keys makes no search when --nearest is not given,
        // and ends with exit code 0. So does a run that asks for none.
        for more in [&["--key-type", "text"][..], &["--nearest", "0"][..]] {
            let table = table_of(more);
            assert_eq!(row_named(&table, "nearest searches"), setting(0));
            assert_eq!(row_named(&table, "nearest k"), setting(10));
            assert_eq!(row_named(&table, "nearest keys found"), count(0));
            let none = ("count".to_string(), "0.000".to_string());
            assert_eq!(row_named(&table, "files per nearest"), none, "{pattern}");
            assert_eq!(row_named(&table, "keys put"), count(KEYS), "{pattern}");
        }
    }

    // Text keys with searches asked for, and a search for no key, are
    // refused: exit code 2, nothing printed and no folder made.
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("store");
    let name = path.to_str().expect("a folder name that is text");
    for (arguments, message) in [
        (
            ["--key-type", "text", "--nearest", "5", "--folder", name],
            "the nearest search needs number keys",
        ),
        (
            ["--key-type", "u64", "--nearest-k", "0", "--folder", name],
            "--nearest-k must be at least 1",
        ),
    ] {
        let (code, output, error_output) = program(&arguments);
        assert_eq!(code, 2, "{arguments:?}");
        assert_eq!(output, "", "{arguments:?}");
        assert!(error_output.starts_with("pli-bench: "), "{error_output}");
        assert!(error_output.contains(message), "{error_output}");
        assert!(!path.exists(), "{arguments:?}");
    }
}
