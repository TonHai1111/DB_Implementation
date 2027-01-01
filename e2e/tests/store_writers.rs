//! The portable store written by eight threads at once.
//!
//! The store has a small bucket capacity and a small log limit, so that
//! full buckets are flushed, ranges are split and the store makes many save
//! points while the threads write. Each thread puts keys of its own, and
//! all of them put again and again to sixteen shared keys. A value names
//! the thread that wrote it and counts the puts of that thread.
//!
//! Afterwards every key of every thread must be there with its value, and
//! every shared key must hold the last value that some thread wrote to it:
//! the store lines the writes up, so one of the threads was the last on
//! each key. Then the store is dropped without a close, which is what a
//! crash of the program leaves, and opened again, and must hold exactly the
//! same.
//!
//! The test runs with `Options::sync_writes` off and on. It checks that the
//! log was written to and forced to disk at most once for each write: the
//! writes that wait together share one write to the log and one forcing.
//! How many of them share one depends on how the threads run, so the test
//! asks for no more than that.
//!
//! The whole test has a time limit: a deadlock fails it and does not hang
//! it.

use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use pli_local::{Interval, Options, Store};

const THREADS: u64 = 8;
const BUCKET_CAPACITY: usize = 4;
const MAX_OPEN_BUCKETS: usize = 4;
/// A record of this test is about 40 bytes, so the store makes a save point
/// about every 10 writes.
const MAX_LOG_BYTES: u64 = 400;
/// The shared keys are 0 to `SHARED_KEYS - 1`.
const SHARED_KEYS: u64 = 16;
/// The puts of one thread: every second one goes to a key of its own, and
/// the others go to the shared keys.
const PUTS: u64 = 200;
/// The puts of all threads.
const WRITES: u64 = THREADS * PUTS;
/// The test takes a second or two. After this long it has failed.
const TIME_LIMIT: Duration = Duration::from_secs(120);

fn options(sync_writes: bool) -> Options {
    Options {
        bucket_capacity: BUCKET_CAPACITY,
        max_open_buckets: MAX_OPEN_BUCKETS,
        max_log_bytes: MAX_LOG_BYTES,
        sync_writes,
    }
}

fn everything() -> Interval {
    Interval::new(0, u64::MAX).expect("0 is not above the highest key")
}

/// The value of the put number `count` of `thread`.
fn value(thread: u64, count: u64) -> Vec<u8> {
    format!("thread {thread} put {count}").into_bytes()
}

/// The key of the put number `count` of `thread`: a key of its own for an
/// even count, above every shared key and apart from the keys of the other
/// threads, and a shared key for an odd count. The threads start at
/// different shared keys and go around them.
fn key(thread: u64, count: u64) -> u64 {
    if count % 2 == 0 {
        (thread + 1) * 10_000 + count
    } else {
        (thread * 3 + count / 2) % SHARED_KEYS
    }
}

/// The puts of one thread. Returns the last value it wrote to each shared
/// key.
fn put_all(store: &Store, thread: u64) -> Vec<Vec<u8>> {
    let mut last = vec![Vec::new(); SHARED_KEYS as usize];
    for count in 0..PUTS {
        let (key, value) = (key(thread, count), value(thread, count));
        store.put(key, &value).expect("put");
        if key < SHARED_KEYS {
            last[key as usize] = value;
        }
    }
    last
}

/// Checks the store against what the threads wrote, where `last[thread]`
/// is what `put_all` returned for the thread. Returns everything the store
/// holds.
fn check(store: &Store, last: &[Vec<Vec<u8>>], when: &str) -> Vec<(u64, Vec<u8>)> {
    // Every key of every thread is there with its value.
    for thread in 0..THREADS {
        for count in (0..PUTS).step_by(2) {
            assert_eq!(
                store.get(&key(thread, count)).expect("get"),
                Some(value(thread, count)),
                "{when}: the put {count} of the thread {thread}"
            );
        }
    }
    // Every shared key holds the last value that some thread wrote to it.
    for shared in 0..SHARED_KEYS {
        let held = store.get(&shared).expect("get").expect("a shared key");
        assert!(
            last.iter().any(|last| last[shared as usize] == held),
            "{when}: the shared key {shared} holds {:?}, which is the last value of no thread",
            String::from_utf8_lossy(&held)
        );
    }
    // And nothing else is there.
    let scanned = store.scan(everything()).expect("scan");
    assert_eq!(scanned.len() as u64, SHARED_KEYS + WRITES / 2, "{when}");
    scanned
}

/// The whole test for one setting, without its time limit.
fn eight_threads_write(sync_writes: bool) {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("store");
    let store = Store::open_with(&path, options(sync_writes)).expect("open a new store");

    let last: Vec<Vec<Vec<u8>>> = thread::scope(|scope| {
        let threads: Vec<_> = (0..THREADS)
            .map(|thread| {
                let store = &store;
                scope.spawn(move || put_all(store, thread))
            })
            .collect();
        threads
            .into_iter()
            .map(|thread| thread.join().expect("a writing thread"))
            .collect()
    });
    // Every thread wrote to every shared key.
    assert!(last.iter().flatten().all(|value| !value.is_empty()));

    // Every put got a sequence number of its own.
    assert_eq!(store.stats().expect("stats").next_sequence, WRITES + 1);
    // The log was written to and forced to disk at most once for each
    // write, and never forced with the option off.
    let counts = store.counts();
    assert!(counts.log_written_to >= 1 && counts.log_written_to <= WRITES);
    assert!(counts.log_forced_to_disk <= WRITES);
    if sync_writes {
        assert_eq!(counts.log_forced_to_disk, counts.log_written_to);
    } else {
        assert_eq!(counts.log_forced_to_disk, 0);
    }
    // Full buckets were flushed and the store made save points.
    assert!(counts.bucket_files >= WRITES / BUCKET_CAPACITY as u64);
    assert!(path.join("store-list").is_file());

    let held = check(&store, &last, "after the threads");
    // A crash of the program: no close.
    drop(store);
    let store = Store::open_with(&path, options(sync_writes)).expect("open the dropped store");
    let held_again = check(&store, &last, "after a drop and an open");
    assert_eq!(held_again, held);
    assert_eq!(store.stats().expect("stats").next_sequence, WRITES + 1);
    store.close().expect("close");
}

/// Runs the test on a thread of its own and waits for it, but not for
/// ever: threads that wait for each other never send.
fn within_the_time_limit(sync_writes: bool) {
    let (sender, receiver) = mpsc::channel();
    let test = thread::spawn(move || {
        eight_threads_write(sync_writes);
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

#[test]
fn eight_threads_write_to_one_store_and_every_write_is_there_after_a_reopen() {
    within_the_time_limit(false);
}

#[test]
fn eight_threads_write_with_sync_writes_and_share_the_forcings_to_disk() {
    within_the_time_limit(true);
}
