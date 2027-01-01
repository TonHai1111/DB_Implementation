//! The portable store across crashes of its program: a store with a small
//! bucket capacity and a small log limit, so that full buckets are flushed
//! and the store makes several save points by itself, runs puts, deletes
//! and puts again from a fixed seed, checked against a plain map kept
//! beside it. Then the store is dropped without a close, which is what a
//! crash of the program leaves, and opened again, and every `get` and
//! several scans are compared with the map. Several rounds: one is closed
//! cleanly, and in one the last bytes are cut off the log before the open,
//! which loses the last write and nothing else.
//!
//! The whole scenario runs twice: once as the store is by default, and once
//! with the option to force every write to disk. In each, the count of the
//! times the log was forced to disk for a write is checked: 0 without the
//! option, and with it the number of the puts and deletes of the store
//! since it was opened. With the option, an open that applied log records
//! makes a save point before it takes new writes, so the log is empty after
//! it; without the option the log is kept.
//!
//! No test here cuts the power. So this shows that the forcing happens, by
//! its count, and that the store behaves the same under both settings. It
//! does not show that the disk kept the data.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use pli_local::{Interval, Options, Store};

const BUCKET_CAPACITY: usize = 8;
const MAX_OPEN_BUCKETS: usize = 4;
/// A record of this test is about 60 bytes, so the store makes a save point
/// about every 30 writes.
const MAX_LOG_BYTES: u64 = 2_000;
/// The keys are multiples of `KEY_STEP` below `KEYS * KEY_STEP`, so there are
/// keys that are never put between the ones that are. Few keys and many
/// operations, so every key is put, deleted and put again.
const KEYS: u64 = 200;
const KEY_STEP: u64 = 10;
const ROUNDS: u32 = 6;
/// The operations of one round. Not a multiple of the bucket capacity, so
/// the open buckets hold entries when the store is dropped.
const OPERATIONS: usize = 701;
/// The round that ends with a close and not with a drop.
const CLOSED_ROUND: u32 = 3;
/// The round after which the end of the log is cut off.
const CUT_ROUND: u32 = 5;
const SEED: u64 = 42;

/// The name of the log in the folder of the store.
const LOG: &str = "store-log";
/// The bytes of a log with no record: its header.
const EMPTY_LOG_LEN: u64 = 13;

/// Numbers that look random and are the same on every run.
struct Numbers(u64);

impl Numbers {
    /// The next number below `limit`.
    fn below(&mut self, limit: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % limit
    }
}

fn options(sync_writes: bool) -> Options {
    Options {
        bucket_capacity: BUCKET_CAPACITY,
        max_open_buckets: MAX_OPEN_BUCKETS,
        max_log_bytes: MAX_LOG_BYTES,
        sync_writes,
    }
}

/// The times a store must have forced its log to disk for a write, after
/// this many puts and deletes since it was opened.
fn forced(sync_writes: bool, writes: usize) -> u64 {
    if sync_writes {
        writes as u64
    } else {
        0
    }
}

fn log_len(path: &Path) -> u64 {
    fs::metadata(path.join(LOG))
        .expect("the log is there")
        .len()
}

fn bucket_files(path: &Path) -> usize {
    fs::read_dir(path)
        .expect("the folder is there")
        .map(|entry| entry.expect("a folder entry").file_name())
        .filter(|name| name.to_string_lossy().starts_with("bucket-"))
        .count()
}

/// What one round did, counted.
#[derive(Debug, Default)]
struct Round {
    puts: usize,
    deletes: usize,
    /// The save points the store made by itself: the times the log was
    /// shorter after a write than before it.
    save_points: usize,
    /// The writes since the last save point: the records in the log.
    writes_in_the_log: u64,
}

/// Runs the operations of one round on the store and on the map: three puts
/// for every two deletes, on keys that look random.
fn run(
    store: &mut Store,
    path: &Path,
    expected: &mut BTreeMap<u64, Vec<u8>>,
    numbers: &mut Numbers,
    round: u32,
    writes_in_the_log: u64,
) -> Round {
    let mut seen = Round {
        writes_in_the_log,
        ..Round::default()
    };
    for position in 0..OPERATIONS {
        let key = numbers.below(KEYS) * KEY_STEP;
        let before = log_len(path);
        if numbers.below(5) < 3 {
            // Every put has a different value, and the lengths differ.
            let mut value = format!("key {key}, round {round}, put {position}").into_bytes();
            value.extend(std::iter::repeat_n(b'.', position % 13));
            store.put(key, &value).expect("put");
            expected.insert(key, value);
            seen.puts += 1;
        } else {
            store.delete(key).expect("delete");
            expected.remove(&key);
            seen.deletes += 1;
        }
        let after = log_len(path);
        if after < before {
            // A save point: the log was started again, empty.
            assert_eq!(after, EMPTY_LOG_LEN, "round {round}, write {position}");
            assert!(before + 100 > MAX_LOG_BYTES);
            seen.save_points += 1;
            seen.writes_in_the_log = 0;
        } else {
            assert!(after <= MAX_LOG_BYTES, "the log is past its limit");
            seen.writes_in_the_log += 1;
        }
    }
    seen
}

/// Compares every `get` and several scans of the store with the map.
fn check(store: &Store, expected: &BTreeMap<u64, Vec<u8>>, when: &str) {
    // Every key that is used, and some of the keys between them, which
    // are never put.
    let used = (0..KEYS).map(|key| key * KEY_STEP);
    let between = (0..KEYS).step_by(7).map(|key| key * KEY_STEP + 5);
    for key in used.chain(between) {
        assert_eq!(
            store.get(&key).expect("get"),
            expected.get(&key).cloned(),
            "key {key}, {when}"
        );
    }
    let highest = (KEYS - 1) * KEY_STEP;
    let ranges = [
        // Everything.
        (0, u64::MAX),
        (0, highest),
        // The lower half, the upper half and a part in the middle.
        (0, highest / 2),
        (highest / 2 + 1, highest),
        (highest / 4, highest / 4 * 3),
        // A few keys, one key, and no key that is used.
        (500, 590),
        (1_000, 1_000),
        (1_001, 1_009),
        (highest + 1, u64::MAX),
    ];
    for (low, high) in ranges {
        let range = Interval::new(low, high).expect("low <= high");
        let part: Vec<(u64, Vec<u8>)> = expected
            .range(low..=high)
            .map(|(&key, value)| (key, value.clone()))
            .collect();
        assert_eq!(
            store.scan(range).expect("scan"),
            part,
            "scan {low} to {high}, {when}"
        );
    }
}

#[test]
fn a_store_dropped_without_a_close_has_every_confirmed_write_after_it_is_opened_again() {
    scenario(false);
}

#[test]
fn a_store_that_forces_its_writes_to_disk_has_them_too_and_counts_the_forcings() {
    scenario(true);
}

/// The whole scenario, with or without the option to force every write to
/// disk.
fn scenario(sync_writes: bool) {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("store");

    // The plain map beside the store: the value of every key that is there.
    let mut expected: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
    let mut numbers = Numbers(SEED);
    let mut store = Store::open_with(&path, options(sync_writes)).expect("open a new store");
    assert_eq!(store.counts().log_forced_to_disk, 0);
    // The records that are in the log when a round starts.
    let mut writes_in_the_log = 0;
    let mut dropped_rounds = 0;

    for round in 1..=ROUNDS {
        let files_before = bucket_files(&path);
        let seen = run(
            &mut store,
            &path,
            &mut expected,
            &mut numbers,
            round,
            writes_in_the_log,
        );
        let when = format!("round {round}");
        check(&store, &expected, &when);

        // The round did what the test is about: puts and deletes, full
        // buckets written to disk, and several save points.
        assert!(seen.puts > 350 && seen.deletes > 200, "{when}: {seen:?}");
        assert!(seen.save_points >= 5, "{when}: {seen:?}");
        let written = bucket_files(&path) - files_before;
        assert!(written >= OPERATIONS / BUCKET_CAPACITY, "{when}: {written}");
        assert_eq!(store.counts().bucket_files as usize, bucket_files(&path));
        assert!(!expected.is_empty() && expected.len() < KEYS as usize);
        // Every put and delete of the round forced the log to disk once
        // with the option, and none did without it. The save points and
        // the gets and scans of the check are not counted.
        assert_eq!(seen.puts + seen.deletes, OPERATIONS, "{when}");
        assert_eq!(
            store.counts().log_forced_to_disk,
            forced(sync_writes, OPERATIONS),
            "{when}"
        );

        // What the store must hold after it is opened again, and the log
        // records the open applies for it.
        let mut applied = seen.writes_in_the_log;
        if round == CLOSED_ROUND {
            // A clean close: a save point, so no record is applied.
            store.close().expect("close");
            assert_eq!(log_len(&path), EMPTY_LOG_LEN, "{when}");
            applied = 0;
        } else if round == CUT_ROUND {
            // One more write, which is not in the map, and then the crash
            // cut its record short: the last bytes of the log are missing.
            let last_key = 7 * KEY_STEP;
            assert!(expected.contains_key(&last_key), "the last write changes");
            let before = log_len(&path);
            store.put(last_key, b"the last write").expect("put");
            // The record: 8 bytes of length and checksum, 17 of kind, key
            // and sequence number, and the 14 of the value.
            assert_eq!(log_len(&path), before + 8 + 17 + 14, "{when}");
            assert_eq!(
                store.get(&last_key).expect("get").as_deref(),
                Some(&b"the last write"[..])
            );
            assert_eq!(
                store.counts().log_forced_to_disk,
                forced(sync_writes, OPERATIONS + 1),
                "{when}"
            );
            drop(store);
            let log = path.join(LOG);
            let bytes = fs::read(&log).expect("read the log");
            fs::write(&log, &bytes[..bytes.len() - 5]).expect("cut the log");
            dropped_rounds += 1;
        } else {
            // A crash: the store is dropped, and no save point is made.
            let before = log_len(&path);
            drop(store);
            assert_eq!(log_len(&path), before, "{when}");
            dropped_rounds += 1;
        }
        assert!(round == CLOSED_ROUND || applied > 0, "{when}: {seen:?}");

        store = Store::open_with(&path, options(sync_writes)).expect("open the store again");
        let when = format!("after the reopen of round {round}");
        assert_eq!(store.counts().log_records_applied, applied, "{when}");
        // The count starts again: applying the log forces nothing.
        assert_eq!(store.counts().log_forced_to_disk, 0, "{when}");
        check(&store, &expected, &when);
        assert_eq!(store.counts().log_forced_to_disk, 0, "{when}");
        if sync_writes {
            // With the option the open does not build on the log of the
            // store before, whose records may never have reached the disk:
            // it made a save point after it applied them, so the log is
            // empty, and the damaged end is gone with it.
            assert_eq!(log_len(&path), EMPTY_LOG_LEN, "{when}");
            writes_in_the_log = 0;
        } else {
            if round == CUT_ROUND {
                // The damaged end is gone from the log.
                let records = log_len(&path) - EMPTY_LOG_LEN;
                assert!(records > 0 && records < MAX_LOG_BYTES, "{when}");
            } else {
                // The log is kept as it was, and new records follow it.
                assert_eq!(log_len(&path) > EMPTY_LOG_LEN, applied > 0, "{when}");
            }
            writes_in_the_log = applied;
        }
    }
    assert_eq!(dropped_rounds, ROUNDS - 1);

    // A last clean close and open: everything is there without the log.
    store.close().expect("close");
    let store = Store::open(&path).expect("open the closed store");
    assert_eq!(store.counts().log_records_applied, 0);
    assert_eq!(store.counts().log_forced_to_disk, 0);
    check(&store, &expected, "after the last close");
    store.close().expect("close the store a last time");
}
