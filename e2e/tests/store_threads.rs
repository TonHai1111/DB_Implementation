//! The portable store shared between threads: one thread writes while four
//! read.
//!
//! The writer applies a list of puts, deletes and puts again that follows
//! from a fixed seed, to a store with a small bucket capacity and a small
//! log limit, so that full buckets are flushed, ranges are split and the
//! store makes many save points while the readers are at work. The four
//! readers call `get` and `scan` in a loop.
//!
//! The test knows what the store holds after every number of the writes.
//! Every scan result must be exactly the store after some number of them,
//! the whole store or the part of it in the scanned range, and for one
//! reader that number never goes down from one scan to the next. Every
//! `get` must give what its key held at such a moment too. At the end the
//! store is compared with a plain map, and once more after a close and an
//! open.
//!
//! The whole test has a time limit: a deadlock fails it and does not hang
//! it.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use pli_local::{Interval, Options, Store};

const BUCKET_CAPACITY: usize = 4;
const MAX_OPEN_BUCKETS: usize = 4;
/// A record of this test is about 35 bytes, so the store makes a save point
/// about every 12 writes.
const MAX_LOG_BYTES: u64 = 400;
/// The keys are multiples of `KEY_STEP` below `KEYS * KEY_STEP`. Few keys
/// and many writes, so every key is put, deleted and put again.
const KEYS: u64 = 48;
const KEY_STEP: u64 = 10;
/// Not a multiple of the bucket capacity, so the open buckets hold entries
/// at the end.
const WRITES: usize = 3_001;
const READERS: u64 = 4;
const SEED: u64 = 48;
/// The test takes a second or two. After this long it has failed.
const TIME_LIMIT: Duration = Duration::from_secs(120);

/// What a store holds: the plain map it is compared with.
type Model = BTreeMap<u64, Vec<u8>>;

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

/// One write: a put of a value under a key, or the delete of a key.
enum Write {
    Put(u64, Vec<u8>),
    Delete(u64),
}

/// The writes of the test, in order: about two puts for every delete. A
/// value names its write, so no two puts write the same value.
fn writes() -> Vec<Write> {
    let mut numbers = Numbers(SEED);
    (0..WRITES)
        .map(|n| {
            let key = numbers.below(KEYS) * KEY_STEP;
            if numbers.below(3) == 0 {
                Write::Delete(key)
            } else {
                Write::Put(key, format!("write {n:05}").into_bytes())
            }
        })
        .collect()
}

/// What the store holds after the first `m` writes, for every `m` from 0 to
/// the number of the writes.
fn models(writes: &[Write]) -> Vec<Model> {
    let mut model = Model::new();
    let mut after = vec![model.clone()];
    for write in writes {
        match write {
            Write::Put(key, value) => model.insert(*key, value.clone()),
            Write::Delete(key) => model.remove(key),
        };
        after.push(model.clone());
    }
    after
}

fn options() -> Options {
    Options {
        bucket_capacity: BUCKET_CAPACITY,
        max_open_buckets: MAX_OPEN_BUCKETS,
        max_log_bytes: MAX_LOG_BYTES,
        ..Options::default()
    }
}

fn range(low: u64, high: u64) -> Interval {
    Interval::new(low, high).expect("low <= high")
}

/// The part of a model in a key range, as a scan returns it.
fn part(model: &Model, range: &Interval) -> Vec<(u64, Vec<u8>)> {
    model
        .range(range.low()..=range.high())
        .map(|(key, value)| (*key, value.clone()))
        .collect()
}

/// The lowest number of writes, not below `from`, after which `holds` is
/// true of the store. A reader that has seen the store after `from` writes
/// can only see that store or a later one, so when there is none, what the
/// reader got was never in the store, or the store went back in time.
fn writes_seen(after: &[Model], from: usize, holds: impl Fn(&Model) -> bool, what: &str) -> usize {
    let found = (from..after.len()).find(|&m| holds(&after[m]));
    found.unwrap_or_else(|| panic!("{what}: not the store after {from} writes or more"))
}

/// What one reader does until the writer is done, and once more after
/// that: a scan of every key, a scan of a part of the keys and a `get`,
/// each checked against the models. Returns the number of its scans.
fn read(store: &Store, after: &[Model], done: &AtomicBool, reader: u64) -> u64 {
    let mut numbers = Numbers(SEED + 1 + reader);
    // The number of writes this reader has seen the store after.
    let mut seen = 0;
    let mut scans = 0;
    let mut finished = false;
    while !finished {
        // Read before the scans, so that the scans after the last write
        // are checked too.
        finished = done.load(Ordering::SeqCst);

        let low = numbers.below(KEYS * KEY_STEP);
        let narrow = range(low, low + numbers.below(KEYS * KEY_STEP / 2));
        for scanned_range in [range(0, u64::MAX), narrow] {
            let scanned = store.scan(scanned_range).expect("scan");
            seen = writes_seen(
                after,
                seen,
                |model| part(model, &scanned_range) == scanned,
                &format!("reader {reader}: the scan of {scanned_range:?} gave {scanned:?}"),
            );
            scans += 1;
        }

        let key = numbers.below(KEYS) * KEY_STEP;
        let got = store.get(&key).expect("get");
        seen = writes_seen(
            after,
            seen,
            |model| model.get(&key) == got.as_ref(),
            &format!("reader {reader}: the key {key} gave {got:?}"),
        );
        // A key that is never put is never there.
        assert_eq!(store.get(&(key + 1)).expect("get"), None);
    }
    // The scan of every key after the last write saw all of them.
    assert_eq!(seen, after.len() - 1, "reader {reader} misses a write");
    scans
}

/// The whole test, without its time limit.
fn one_thread_writes_while_four_read() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("store");
    let writes = writes();
    let after = models(&writes);
    let store = Store::open_with(&path, options()).expect("open a new store");
    let done = AtomicBool::new(false);

    thread::scope(|scope| {
        let readers: Vec<_> = (0..READERS)
            .map(|reader| {
                let (store, after, done) = (&store, &after, &done);
                scope.spawn(move || read(store, after, done, reader))
            })
            .collect();
        let writer = scope.spawn(|| {
            for write in &writes {
                match write {
                    Write::Put(key, value) => store.put(*key, value).expect("put"),
                    Write::Delete(key) => store.delete(*key).expect("delete"),
                }
            }
        });
        // The readers stop also when the writer has failed.
        let written = writer.join();
        done.store(true, Ordering::SeqCst);
        for reader in readers {
            let scans = reader.join().expect("a reader");
            assert!(scans >= 2);
        }
        written.expect("the writer");
    });

    // Full buckets were flushed and the store made save points while the
    // readers read: there are far more bucket files than a store that only
    // flushed full buckets would have, and the list is there.
    let counts = store.counts();
    assert!(counts.bucket_files > (WRITES / BUCKET_CAPACITY) as u64);
    assert!(counts.files_read_by_scan > 0);
    assert!(path.join("store-list").is_file());

    // The store against the plain map.
    let model = after.last().expect("the store after every write");
    let everything = range(0, u64::MAX);
    let compare = |store: &Store, when: &str| {
        assert_eq!(
            store.scan(everything).expect("scan"),
            part(model, &everything),
            "{when}"
        );
        for key in 0..KEYS * KEY_STEP {
            assert_eq!(
                store.get(&key).expect("get").as_ref(),
                model.get(&key),
                "{when}"
            );
        }
    };
    assert!(!model.is_empty() && (model.len() as u64) < KEYS);
    compare(&store, "after the threads");
    store.close().expect("close");
    let store = Store::open_with(&path, options()).expect("open the closed store");
    compare(&store, "after a close and an open");
}

#[test]
fn readers_see_the_store_after_some_number_of_the_writes_and_never_an_older_one() {
    // The test runs on a thread of its own, and this one waits for it, but
    // not for ever: threads that wait for each other never send.
    let (sender, receiver) = mpsc::channel();
    let test = thread::spawn(move || {
        one_thread_writes_while_four_read();
        sender.send(()).expect("the test waits for this");
    });
    match receiver.recv_timeout(TIME_LIMIT) {
        Ok(()) => test.join().expect("the test"),
        // The test panicked: this gives its panic as the failure.
        Err(mpsc::RecvTimeoutError::Disconnected) => test.join().expect("the test"),
        Err(mpsc::RecvTimeoutError::Timeout) => {
            panic!("not done after {TIME_LIMIT:?}: the threads wait for each other")
        }
    }
}
