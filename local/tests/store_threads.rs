//! One store used by several threads: some read while one writes. Every
//! read must give the store as it was at one moment, after some number of
//! the writes, through flushes of full buckets, splits of ranges and save
//! points.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;

use pli_local::{Interval, Options, Store};

/// The keys the tests write: 0 to `KEYS - 1`.
const KEYS: u64 = 12;
/// The writes of a test. Not a multiple of the bucket capacity, so the open
/// buckets hold entries at the end.
const WRITES: u64 = 601;

/// A store with buckets of 3 entries and up to 4 open buckets, which makes
/// a save point about every 6 writes: a record of these tests is 25 or 31
/// bytes.
fn options(sync_writes: bool) -> Options {
    Options {
        bucket_capacity: 3,
        max_open_buckets: 4,
        max_log_bytes: 180,
        sync_writes,
    }
}

fn everything() -> Interval {
    Interval::new(0, u64::MAX).expect("0 is not above the highest key")
}

/// The write `n`: its key, and the value of a put or `None` for a delete.
/// Every key is put for a round, deleted in the next round, and put again
/// in the two rounds after that. A value says which write put it.
fn write(n: u64) -> (u64, Option<Vec<u8>>) {
    let key = n % KEYS;
    let round = n / KEYS;
    let value = (round % 4 != 1).then(|| format!("{n:06}").into_bytes());
    (key, value)
}

fn apply(store: &Store, n: u64) {
    match write(n) {
        (key, Some(value)) => store.put(key, &value).expect("put"),
        (key, None) => store.delete(key).expect("delete"),
    }
}

/// What the store holds after the first `m` writes, for every `m` from 0 to
/// `WRITES`.
fn stores_after_each_write() -> Vec<BTreeMap<u64, Vec<u8>>> {
    let mut map = BTreeMap::new();
    let mut after = vec![map.clone()];
    for n in 0..WRITES {
        match write(n) {
            (key, Some(value)) => map.insert(key, value),
            (key, None) => map.remove(&key),
        };
        after.push(map.clone());
    }
    after
}

/// The lowest number of writes, not below `from`, after which `holds` is
/// true of the store. Fails when there is none: then what the reader got
/// was never in the store, or the store went back in time.
fn writes_seen(
    after: &[BTreeMap<u64, Vec<u8>>],
    from: usize,
    holds: impl Fn(&BTreeMap<u64, Vec<u8>>) -> bool,
    what: &str,
) -> usize {
    let found = (from..after.len()).find(|&m| holds(&after[m]));
    found.unwrap_or_else(|| panic!("{what}: not the store after {from} writes or more"))
}

/// Reads in a loop until `done` is set, and then once more. Every scan must
/// be the whole store after some number of the writes, and that number
/// never goes down. Every `get` must give what its key held at that moment
/// or later.
fn read(store: &Store, after: &[BTreeMap<u64, Vec<u8>>], done: &AtomicBool, reader: u64) {
    let mut seen = 0;
    let mut key = reader;
    let (mut bucket_files, mut files_read_by_scan) = (0, 0);
    let mut finished = false;
    while !finished {
        // Read before the scan, so the scan after the last write is
        // checked too.
        finished = done.load(Ordering::SeqCst);
        let scanned = store.scan(everything()).expect("scan");
        seen = writes_seen(
            after,
            seen,
            |map| map.iter().map(|(k, v)| (*k, v.clone())).eq(scanned.clone()),
            &format!("the scan {scanned:?}"),
        );
        key = (key + 5) % KEYS;
        let got = store.get(&key).expect("get");
        seen = writes_seen(
            after,
            seen,
            |map| map.get(&key) == got.as_ref(),
            &format!("the value {got:?} of the key {key}"),
        );
        // The counts only go up.
        let counts = store.counts();
        assert!(counts.bucket_files >= bucket_files);
        assert!(counts.files_read_by_scan >= files_read_by_scan);
        (bucket_files, files_read_by_scan) = (counts.bucket_files, counts.files_read_by_scan);
    }
    assert_eq!(seen, after.len() - 1, "the last scan misses a write");
}

/// One thread writes and three read, and at the end the store holds what
/// the writes give, also after a close and an open.
fn readers_and_a_writer(sync_writes: bool) {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let store = Store::open_with(folder.path(), options(sync_writes)).expect("open the store");
    let after = stores_after_each_write();
    let done = AtomicBool::new(false);
    thread::scope(|scope| {
        for reader in 0..3 {
            let (store, after, done) = (&store, &after, &done);
            scope.spawn(move || read(store, after, done, reader));
        }
        for n in 0..WRITES {
            apply(&store, n);
        }
        done.store(true, Ordering::SeqCst);
    });

    // Full buckets were written, and the store made save points.
    let counts = store.counts();
    assert!(counts.bucket_files > WRITES / 3);
    assert!(folder.path().join("store-list").is_file());
    let forced = if sync_writes { WRITES } else { 0 };
    assert_eq!(counts.log_forced_to_disk, forced);

    let last = after.last().expect("the store after every write");
    let expected: Vec<(u64, Vec<u8>)> = last.iter().map(|(k, v)| (*k, v.clone())).collect();
    assert_eq!(store.scan(everything()).expect("scan"), expected);
    store.close().expect("close");
    let store = Store::open_with(folder.path(), options(sync_writes)).expect("open again");
    assert_eq!(store.scan(everything()).expect("scan"), expected);
}

#[test]
fn a_store_is_send_and_sync() {
    // This only compiles when it is true.
    fn assert_send_and_sync<T: Send + Sync>() {}
    assert_send_and_sync::<Store>();
}

#[test]
fn readers_get_whole_writes_in_order_while_a_thread_writes() {
    readers_and_a_writer(false);
}

#[test]
fn readers_get_whole_writes_in_order_while_a_thread_forces_every_write_to_disk() {
    readers_and_a_writer(true);
}

#[test]
fn a_store_in_an_arc_is_written_by_one_thread_and_read_by_another() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let store = Store::open_with(folder.path(), options(false)).expect("open the store");
    let store = Arc::new(store);
    let writer = {
        let store = Arc::clone(&store);
        thread::spawn(move || {
            for key in 0..200u64 {
                store.put(key, &key.to_le_bytes()).expect("put");
                if key % 2 == 1 {
                    store.delete(key - 1).expect("delete");
                }
            }
        })
    };
    let reader = {
        let store = Arc::clone(&store);
        thread::spawn(move || {
            // The keys are put in ascending order, and an even key is
            // deleted right after the odd key above it is put. So a scan
            // holds every odd key up to its highest key, and at most one
            // even key: the highest key itself, or the one below it.
            // The highest key never goes down, and the last write is the
            // delete of the key 198.
            let mut last = 0;
            let mut held = 0;
            while (last, held) != (199, 100) {
                let scanned = store.scan(everything()).expect("scan");
                let keys: Vec<u64> = scanned.iter().map(|(key, _)| *key).collect();
                let highest = keys.last().copied().unwrap_or(0);
                let (even, odd): (Vec<u64>, Vec<u64>) = keys.iter().partition(|&key| key % 2 == 0);
                let every_odd: Vec<u64> = (0..=highest).filter(|key| key % 2 == 1).collect();
                assert_eq!(odd, every_odd, "{keys:?}");
                assert!(even.len() <= 1, "{keys:?}");
                assert!(even.iter().all(|key| key + 1 >= highest), "{keys:?}");
                assert!(highest >= last, "a scan went back in time");
                (last, held) = (highest, keys.len());
                for (key, value) in scanned {
                    assert_eq!(value, key.to_le_bytes());
                }
            }
        })
    };
    writer.join().expect("the writer");
    reader.join().expect("the reader");
    // Every thread has given its `Arc` back, so the store can be closed.
    let store = Arc::try_unwrap(store).expect("the only owner");
    assert_eq!(store.scan(everything()).expect("scan").len(), 100);
    assert_eq!(store.get(&198).expect("get"), None);
    assert_eq!(
        store.get(&199).expect("get"),
        Some(199u64.to_le_bytes().to_vec())
    );
    store.close().expect("close");
}
