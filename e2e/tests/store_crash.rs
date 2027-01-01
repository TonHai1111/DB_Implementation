//! The portable store across real crashes of its program: a program that
//! writes to a store is killed at many different moments, and the store is
//! checked each time.
//!
//! `pli-e2e` has no program of its own, so the test starts this test
//! program a second time, as a child process, with only the test
//! `the_child_program` and with environment variables that tell it what to
//! do. The child opens a store with a small bucket capacity and a small log
//! limit, so that full buckets are flushed and save points are made every
//! few writes, and runs a long list of puts, deletes and puts again that
//! follows from a fixed seed. After each write has returned, it reports
//! that write to its parent with a line on its standard output.
//!
//! The parent reads the reports, kills the child with `Child::kill` at a
//! moment that follows from a fixed seed, reads every report the child got
//! out and waits for the child to end. Then it opens the store in its own
//! process and checks:
//!
//! - the lock on the folder is free, and the store opens;
//! - with `n` writes reported, the store holds exactly what the first `n`
//!   writes of the list give, or what the first `n + 1` give: the one write
//!   that was in flight when the child was killed may be there or not, and
//!   nothing else may differ. Every key is checked with `get`, and the
//!   whole key range with `scan`;
//! - the store still works: the parent writes more, closes the store, opens
//!   it and reads everything back.
//!
//! There are 44 kills, half with `Options::sync_writes` on and half with it
//! off. Before the kills, the parent runs the list once on a store of its
//! own and notes which writes flush a full bucket and which make a save
//! point. The kills are placed with that: some before the child has
//! written anything or just after, some when the write before a flush has
//! been reported, some when the write before a save point has been
//! reported, and some anywhere in the run.
//!
//! In every second round the store is killed a second time before the
//! parent opens it: the child is started again, only opens the store, again
//! and again, which is the recovery, and is killed while it does that. The
//! parent then checks the store in the same way: a store that is killed
//! during recovery still recovers.
//!
//! # What this test does not show
//!
//! It kills the program and not the machine. What a killed program had
//! handed to the operating system is still written to the disk by the
//! operating system, so this test says nothing about a power cut or a crash
//! of the operating system, with either setting of `sync_writes`.
//!
//! And a kill cannot be aimed at one instruction. The parent kills when it
//! has read a certain report, and the child has moved on by then, so the
//! kill lands in that write or in one of the next few. The test makes many
//! kills around the flushes and the save points; it does not show that one
//! landed inside a given step of them.

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

use pli_local::{Error, Interval, Options, Store};

const BUCKET_CAPACITY: usize = 4;
const MAX_OPEN_BUCKETS: usize = 4;
/// A record of this test is about 50 bytes, so the store makes a save point
/// about every 10 writes.
const MAX_LOG_BYTES: u64 = 500;
/// The keys are multiples of `KEY_STEP` below `KEYS * KEY_STEP`, so there are
/// keys that are never put between the ones that are. Few keys and many
/// writes, so keys are put, deleted and put again.
const KEYS: u64 = 60;
const KEY_STEP: u64 = 10;
/// The seed of the list of writes of the child.
const WRITES_SEED: u64 = 46;
/// The writes of the list. The child is killed long before its end.
const WRITES: usize = 100_000;
/// The highest number of reports after which the child is killed. A write
/// that is forced to disk takes far longer, so there are fewer of them.
const LAST_KILL: usize = 600;
const LAST_KILL_SYNC_WRITES: usize = 120;
/// The kills of each of the two tests.
const KILLS: usize = 22;
/// The writes of the parent after each kill.
const MORE_WRITES: usize = 40;

/// The name of the log in the folder of the store.
const LOG: &str = "store-log";

/// Set in the child: what it does, `WRITE` or `RECOVER`.
const TASK: &str = "PLI_STORE_CRASH_TEST_TASK";
const WRITE: &str = "write";
const RECOVER: &str = "recover";
/// Set in the child: the folder of the store.
const FOLDER: &str = "PLI_STORE_CRASH_TEST_FOLDER";
/// Set in the child: `1` when the store forces every write to disk, or `0`.
const SYNC_WRITES: &str = "PLI_STORE_CRASH_TEST_SYNC_WRITES";

/// Every report of the child starts with this. The test program writes
/// lines of its own to the standard output, which do not.
const REPORT: &str = "pli-crash ";
/// The report of the child that only recovers: it is about to open the
/// store.
const RECOVERING: &str = "recovering";

/// The longest the tests wait for the lock of a program that has ended, and
/// the longest a child that only recovers lives.
const PATIENCE: Duration = Duration::from_secs(60);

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

/// One write: a put of a value, or with `None` a delete.
type Write1 = (u64, Option<Vec<u8>>);

/// A list of writes that follows from the seed: three puts for every two
/// deletes, on keys that look random. Write `position` of the list is the
/// same however many writes are taken.
struct Writes {
    numbers: Numbers,
    position: usize,
    name: &'static str,
}

impl Writes {
    fn new(seed: u64, name: &'static str) -> Writes {
        Writes {
            numbers: Numbers(seed),
            position: 0,
            name,
        }
    }
}

impl Iterator for Writes {
    type Item = Write1;

    fn next(&mut self) -> Option<Write1> {
        self.position += 1;
        let key = self.numbers.below(KEYS) * KEY_STEP;
        if self.numbers.below(5) < 3 {
            // Every put has a different value, and the lengths differ.
            let mut value = format!("key {key}, {} {}", self.name, self.position).into_bytes();
            value.extend(std::iter::repeat_n(b'.', self.position % 13));
            Some((key, Some(value)))
        } else {
            Some((key, None))
        }
    }
}

/// The list of writes of the child.
fn child_writes() -> impl Iterator<Item = Write1> {
    Writes::new(WRITES_SEED, "write").take(WRITES)
}

fn write_to_store(store: &mut Store, write: &Write1) {
    match write {
        (key, Some(value)) => store.put(*key, value).expect("put"),
        (key, None) => store.delete(*key).expect("delete"),
    }
}

fn write_to_map(map: &mut BTreeMap<u64, Vec<u8>>, write: &Write1) {
    match write {
        (key, Some(value)) => map.insert(*key, value.clone()),
        (key, None) => map.remove(key),
    };
}

/// Opens the store, and waits for the lock on its folder when a program
/// that has ended held it: the operating system releases the lock when it
/// has closed the files of that program, which can be a moment after its
/// end. Any other error fails the test, and so does a lock that stays.
fn open(path: &Path, sync_writes: bool, when: &str) -> Store {
    let start = Instant::now();
    loop {
        match Store::open_with(path, options(sync_writes)) {
            Ok(store) => return store,
            Err(Error::InUse) if start.elapsed() < PATIENCE => sleep(Duration::from_millis(5)),
            Err(error) => panic!("the store does not open, {when}: {error}"),
        }
    }
}

/// What the child does. `the_store_survives_kills` and its sister start
/// this test program again with only this test and with `TASK` set. Without
/// `TASK` it does nothing.
///
/// With `WRITE` it opens the store, runs the list of writes and reports
/// each one when it has returned, until it is killed. With `RECOVER` it
/// reports that it starts, and then opens the store and drops it, again and
/// again, until it is killed.
#[test]
fn the_child_program() {
    let Some(task) = std::env::var_os(TASK) else {
        return;
    };
    let path = std::env::var_os(FOLDER).expect("the folder of the store");
    let path = Path::new(&path);
    let sync_writes = std::env::var_os(SYNC_WRITES).expect("the setting") == "1";
    // A line of the test program may be unfinished on the standard output.
    let report = |text: &str| {
        let mut out = std::io::stdout().lock();
        out.write_all(format!("\n{REPORT}{text}\n").as_bytes())
            .and_then(|()| out.flush())
            .is_ok()
    };

    if task == RECOVER {
        if !report(RECOVERING) {
            return;
        }
        // Not for ever: a test that failed must not leave this program
        // behind.
        let start = Instant::now();
        while start.elapsed() < PATIENCE {
            drop(open(path, sync_writes, "in the child that recovers"));
        }
        return;
    }

    assert_eq!(task, WRITE);
    let mut store = open(path, sync_writes, "in the child that writes");
    for (position, write) in child_writes().enumerate() {
        write_to_store(&mut store, &write);
        // The parent is gone when the report fails: a test that failed must
        // not leave this program behind.
        if !report(&(position + 1).to_string()) {
            return;
        }
    }
}

/// Starts this test program again as the child, with its standard output
/// in a pipe.
fn start_child(task: &str, path: &Path, sync_writes: bool) -> Child {
    let this_program = std::env::current_exe().expect("the path of this test program");
    Command::new(this_program)
        .args(["--exact", "the_child_program", "--nocapture"])
        .env(TASK, task)
        .env(FOLDER, path)
        .env(SYNC_WRITES, if sync_writes { "1" } else { "0" })
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()
        .expect("start the child")
}

/// Reads the standard output of the child until it has given this many
/// reports, waits for the delay, kills the child, reads every report the
/// child got out and waits for the child to end. It returns the reports,
/// without their marker.
fn kill_after(mut child: Child, reports: usize, delay: Duration, when: &str) -> Vec<String> {
    let mut output = BufReader::new(child.stdout.take().expect("the pipe"));
    let mut text = String::new();
    let mut seen = 0;
    while seen < reports {
        let before = text.len();
        let read = output.read_line(&mut text).expect("read a report");
        assert!(read > 0, "the child ended by itself, {when}: {text}");
        if text[before..].starts_with(REPORT) {
            seen += 1;
        }
    }
    sleep(delay);
    child.kill().expect("kill the child");
    // The pipe ends when the child has ended, so this reads everything the
    // child wrote before it was killed.
    let mut rest = Vec::new();
    output
        .read_to_end(&mut rest)
        .expect("read the last reports");
    text.push_str(&String::from_utf8_lossy(&rest));
    let status = child.wait().expect("wait for the child");
    assert!(!status.success(), "the child was not killed, {when}");

    // A line with no end is a report that was cut short by the kill: its
    // write had returned, and it counts as the write in flight.
    let complete = text.rfind('\n').map_or("", |end| &text[..end]);
    complete
        .lines()
        .filter_map(|line| line.strip_prefix(REPORT))
        .map(str::to_string)
        .collect()
}

/// Compares the whole store with the map: every key with `get`, also keys
/// that are never put, and the whole key range and parts of it with `scan`.
fn check(store: &Store, expected: &BTreeMap<u64, Vec<u8>>, when: &str) {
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
        (0, u64::MAX),
        (0, highest),
        (0, highest / 2),
        (highest / 2 + 1, highest),
        (highest / 4, highest / 4 * 3),
        (100, 100),
        (101, 109),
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

/// Where the list of writes flushes a full bucket and where it makes a save
/// point, on a new store with the options of the test: the positions of
/// those writes, counted from 1, among the first `LAST_KILL`. The same list
/// does the same in the child, with either setting of `sync_writes`.
struct Moments {
    flushes: Vec<usize>,
    save_points: Vec<usize>,
}

fn moments() -> Moments {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("store");
    let mut store = open(&path, false, "for the moments");
    let log_len = || fs::metadata(path.join(LOG)).expect("the log").len();
    let mut found = Moments {
        flushes: Vec::new(),
        save_points: Vec::new(),
    };
    for (position, write) in child_writes().enumerate().take(LAST_KILL + 1) {
        let log_before = log_len();
        let files_before = store.counts().bucket_files;
        write_to_store(&mut store, &write);
        if log_len() < log_before {
            found.save_points.push(position + 1);
        } else if store.counts().bucket_files > files_before {
            found.flushes.push(position + 1);
        }
    }
    found
}

/// The moments of the kills of one test: for each, the number of reports
/// the parent reads before it kills, and how long it waits then.
fn kills(sync_writes: bool, numbers: &mut Numbers) -> Vec<(usize, Duration)> {
    let last = if sync_writes {
        LAST_KILL_SYNC_WRITES
    } else {
        LAST_KILL
    };
    let moments = moments();
    let below = |positions: &[usize]| -> Vec<usize> {
        positions
            .iter()
            .copied()
            .filter(|&position| position <= last)
            .collect()
    };
    let flushes = below(&moments.flushes);
    let save_points = below(&moments.save_points);
    // The store of the test does what the test is about.
    assert!(flushes.len() >= 8, "{flushes:?}");
    assert!(save_points.len() >= 8, "{save_points:?}");

    let mut kills = Vec::new();
    // Early: while the child starts or opens the new store, and at its
    // first writes.
    for reports in [0, 0, 0, 1, 2] {
        let delay = Duration::from_micros(numbers.below(2_500));
        kills.push((reports, delay));
    }
    while kills.len() < KILLS {
        let reports = match kills.len() % 3 {
            // The write before a save point has been reported.
            0 => save_points[numbers.below(save_points.len() as u64) as usize] - 1,
            // The write before a flush has been reported.
            1 => flushes[numbers.below(flushes.len() as u64) as usize] - 1,
            // Anywhere.
            _ => numbers.below(last as u64 + 1) as usize,
        };
        let delay = Duration::from_micros(numbers.below(300));
        kills.push((reports, delay));
    }
    kills
}

/// The whole test with one setting of `sync_writes`: `KILLS` rounds, each
/// with a new store, a child that writes and is killed, in every second
/// round a child that recovers and is killed, and the checks of the store.
fn scenario(sync_writes: bool, seed: u64) {
    let mut numbers = Numbers(seed);
    let kills = kills(sync_writes, &mut numbers);
    assert_eq!(kills.len(), KILLS);
    let mut killed_during_writes = 0;

    for (round, (reports, delay)) in kills.into_iter().enumerate() {
        let when = format!(
            "round {round}, sync_writes {sync_writes}, killed after {reports} reports and {delay:?}"
        );
        let folder = tempfile::tempdir().expect("a temporary folder");
        let path = folder.path().join("store");

        let child = start_child(WRITE, &path, sync_writes);
        let reported = kill_after(child, reports, delay, &when);
        // The reports are the writes 1, 2, 3 and so on, with none left out.
        let n = reported.len();
        let numbered: Vec<String> = (1..=n).map(|position| position.to_string()).collect();
        assert_eq!(reported, numbered, "{when}");
        assert!(n >= reports && n < WRITES, "{n} reports, {when}");
        if n > 0 {
            killed_during_writes += 1;
        }
        let when = format!("{when}, {n} writes reported");

        if round % 2 == 1 {
            // The store is killed again, while it recovers.
            let child = start_child(RECOVER, &path, sync_writes);
            let delay = Duration::from_micros(numbers.below(3_000));
            let reported = kill_after(child, 1, delay, &when);
            assert_eq!(reported, [RECOVERING], "{when}");
        }

        // What the first `n` writes give, and what the first `n + 1` give.
        let mut writes = child_writes();
        let mut expected = BTreeMap::new();
        for write in writes.by_ref().take(n) {
            write_to_map(&mut expected, &write);
        }
        let mut with_one_more = expected.clone();
        write_to_map(&mut with_one_more, &writes.next().expect("a long list"));

        // The lock is free and the store opens.
        let mut store = open(&path, sync_writes, &when);
        let all = Interval::new(0, u64::MAX).expect("low <= high");
        let held: BTreeMap<u64, Vec<u8>> = store.scan(all).expect("scan").into_iter().collect();
        if held != expected {
            // The write in flight is there. Nothing else may differ.
            assert_eq!(held, with_one_more, "{when}");
            expected = with_one_more;
        }
        check(&store, &expected, &when);

        // The store still works: more writes, a close, an open, and
        // everything is read back.
        for write in Writes::new(seed + round as u64, "later write").take(MORE_WRITES) {
            write_to_store(&mut store, &write);
            write_to_map(&mut expected, &write);
        }
        check(&store, &expected, &format!("{when}, after more writes"));
        store.close().expect("close");
        let store = open(&path, sync_writes, &when);
        assert_eq!(store.counts().log_records_applied, 0, "{when}");
        check(&store, &expected, &format!("{when}, after the close"));
        store.close().expect("close the store a last time");
    }
    // All but the earliest kills landed while the child wrote.
    assert!(killed_during_writes >= KILLS - 5, "{killed_during_writes}");
}

#[test]
fn a_store_whose_program_is_killed_holds_every_reported_write() {
    scenario(false, 4_600);
}

#[test]
fn a_store_that_forces_its_writes_to_disk_and_is_killed_holds_them_too() {
    scenario(true, 4_601);
}
