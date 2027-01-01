//! One store written by several threads at once, with puts and deletes,
//! while another thread reads. The writes of one thread keep their order,
//! every write gets a sequence number of its own, and the log is written
//! to and forced to disk at most once for each write.

use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use pli_local::{Interval, Options, Store};

const WRITERS: u64 = 4;
/// The rounds of a writer. A round is three writes.
const ROUNDS: u64 = 150;
/// The writes of all writers.
const WRITES: u64 = WRITERS * ROUNDS * 3;
/// The key every writer puts in every round.
const SHARED_KEY: u64 = 1_000_000;

/// A store with buckets of 3 entries and up to 4 open buckets, which makes
/// a save point every few writes.
fn options(sync_writes: bool) -> Options {
    Options {
        bucket_capacity: 3,
        max_open_buckets: 4,
        max_log_bytes: 300,
        sync_writes,
    }
}

fn everything() -> Interval {
    Interval::new(0, u64::MAX).expect("0 is not above the highest key")
}

/// The key that the writer counts its rounds in.
fn counter_key(writer: u64) -> u64 {
    writer
}

/// The key the writer puts in the round, and deletes again when the round
/// is a multiple of 3.
fn round_key(writer: u64, round: u64) -> u64 {
    (writer + 1) * 1_000 + round
}

/// The rounds of one writer: it puts the round into its counter key, puts
/// a key of the round, deletes that key in every third round, and puts the
/// shared key otherwise.
fn write(store: &Store, writer: u64) {
    for round in 0..ROUNDS {
        store
            .put(counter_key(writer), &round.to_le_bytes())
            .expect("put the counter");
        let key = round_key(writer, round);
        store.put(key, &key.to_le_bytes()).expect("put");
        if round % 3 == 0 {
            store.delete(key).expect("delete");
        } else {
            store
                .put(SHARED_KEY, &writer.to_le_bytes())
                .expect("put the shared key");
        }
    }
}

fn number(value: &[u8]) -> u64 {
    u64::from_le_bytes(value.try_into().expect("a value of 8 bytes"))
}

/// Reads until `done` is set. The counter of a writer never goes back, and
/// a key of a round is only there when the counter has reached the round:
/// the writes of one thread keep their order.
fn read(store: &Store, done: &AtomicBool) {
    let mut counters = [None; WRITERS as usize];
    let mut finished = false;
    while !finished {
        finished = done.load(Ordering::SeqCst);
        let scanned = store.scan(everything()).expect("scan");
        for writer in 0..WRITERS {
            let counter = scanned
                .iter()
                .find(|(key, _)| *key == counter_key(writer))
                .map(|(_, value)| number(value));
            assert!(counter >= counters[writer as usize], "a counter went back");
            counters[writer as usize] = counter;
            let rounds = round_key(writer, 0)..round_key(writer, ROUNDS);
            for (key, _) in scanned.iter().filter(|(key, _)| rounds.contains(key)) {
                let round = key - round_key(writer, 0);
                assert!(counter >= Some(round), "the key {key} before its round");
            }
        }
    }
    assert_eq!(counters, [Some(ROUNDS - 1); WRITERS as usize]);
}

/// What the store must hold when every writer is done.
fn check(store: &Store, when: &str) {
    let scanned = store.scan(everything()).expect("scan");
    let mut expected = Vec::new();
    for writer in 0..WRITERS {
        expected.push((counter_key(writer), (ROUNDS - 1).to_le_bytes().to_vec()));
    }
    for writer in 0..WRITERS {
        for round in (0..ROUNDS).filter(|round| round % 3 != 0) {
            let key = round_key(writer, round);
            expected.push((key, key.to_le_bytes().to_vec()));
        }
    }
    let (shared, rest) = scanned.split_last().expect("the store holds keys");
    assert_eq!(rest, expected, "{when}");
    // The last put of the shared key is the last one of some writer.
    assert_eq!(shared.0, SHARED_KEY, "{when}");
    assert!(number(&shared.1) < WRITERS, "{when}");
}

fn several_threads_write(sync_writes: bool) {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let store = Store::open_with(folder.path(), options(sync_writes)).expect("open the store");
    let done = AtomicBool::new(false);
    thread::scope(|scope| {
        let reader = scope.spawn(|| read(&store, &done));
        let writers: Vec<_> = (0..WRITERS)
            .map(|writer| {
                let store = &store;
                scope.spawn(move || write(store, writer))
            })
            .collect();
        // The reader stops also when a writer has failed.
        let written: Vec<_> = writers.into_iter().map(|writer| writer.join()).collect();
        done.store(true, Ordering::SeqCst);
        reader.join().expect("the reader");
        for writer in written {
            writer.expect("a writer");
        }
    });

    // Every write got a sequence number of its own.
    assert_eq!(store.stats().expect("stats").next_sequence, WRITES + 1);
    // The log was written to at most once for each write, and forced to
    // disk once for each of those writes to it when the option is on.
    let counts = store.counts();
    assert!(counts.log_written_to >= 1);
    assert!(counts.log_written_to <= WRITES);
    let forced = if sync_writes {
        counts.log_written_to
    } else {
        0
    };
    assert_eq!(counts.log_forced_to_disk, forced);
    assert!(counts.bucket_files > WRITES / 3);

    check(&store, "after the threads");
    let shared = store.get(&SHARED_KEY).expect("get");
    // A store that is dropped without a close gives the same back, from
    // its log: the order after a recovery is the order of the writes.
    drop(store);
    let store = Store::open_with(folder.path(), options(sync_writes)).expect("open again");
    check(&store, "after a drop and an open");
    assert_eq!(store.get(&SHARED_KEY).expect("get"), shared);
    assert_eq!(store.stats().expect("stats").next_sequence, WRITES + 1);
    store.close().expect("close");
}

#[test]
fn several_threads_put_and_delete_at_once() {
    several_threads_write(false);
}

#[test]
fn several_threads_put_and_delete_at_once_and_share_the_forcings_to_disk() {
    several_threads_write(true);
}

#[test]
fn with_one_thread_the_log_is_written_to_once_for_each_write() {
    for sync_writes in [false, true] {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let store = Store::open_with(folder.path(), options(sync_writes)).expect("open the store");
        write(&store, 0);
        let counts = store.counts();
        assert_eq!(counts.log_written_to, ROUNDS * 3);
        let forced = if sync_writes { ROUNDS * 3 } else { 0 };
        assert_eq!(counts.log_forced_to_disk, forced);
        store.close().expect("close");
    }
}
