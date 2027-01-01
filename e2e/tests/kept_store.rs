//! The kept stores: store folders that were written once, are committed
//! under `e2e/tests/data/`, and must be read by every build on every system.
//! One is in the formats of today, one in the formats of issue 111, from
//! before the list named its key type, one in the formats of issue 110,
//! from before a log named its key type, one in the formats of issue 47, from
//! before a bucket file named its key type, and one in the formats of
//! milestone 1.
//!
//! Each folder is copied to a temporary folder and the copy is opened, so
//! this test never writes into the repository. Every key and a scan of the
//! whole key range are compared with the content written out here.
//!
//! The folders are never written again. `kept_store_write.rs` wrote them,
//! and `docs/file-formats.md` says when a new folder is added next to them.

use std::fs;
use std::path::{Path, PathBuf};

use pli_local::{check, Interval, Store};

/// Written by the code of issue 123: bucket files of version 3, which name
/// the key type `u64`, with puts and deletes, a list of version 3, which
/// names the key type `u64` too and holds the starts of four open buckets,
/// and a log of version 2, which names the key type as well and holds
/// writes which are in no bucket file, as a store has after a crash.
const TODAY: &str = "store-bucket-3-list-3-log-2";

/// Written by the code of issue 111: bucket files of version 3, which name
/// the key type `u64`, with puts and deletes, a list of version 2, and a
/// log of version 2, which names the key type `u64` too and holds writes
/// which are in no bucket file, as a store has after a crash.
const ISSUE_111: &str = "store-bucket-3-list-2-log-2";

/// Written by the code of issue 110: bucket files of version 3, which name
/// the key type `u64`, with puts and deletes, a list of version 2, and a
/// log of version 1 that holds writes which are in no bucket file, as a
/// store has after a crash.
const ISSUE_110: &str = "store-bucket-3-list-2-log-1";

/// Written by the code of issue 47: bucket files of version 2 with puts and
/// deletes, a list of version 2, and a log of version 1 that holds writes
/// which are in no bucket file, as a store has after a crash.
const ISSUE_47: &str = "store-bucket-2-list-2-log-1";

/// In the formats of milestone 1: bucket files of version 1 and a list of
/// version 2, with no log.
const MILESTONE_1: &str = "store-bucket-1-list-2";

/// The folder of the kept stores in the repository.
fn data_folder() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("data")
}

/// The names of the files in a folder, sorted.
fn file_names(folder: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(folder)
        .expect("the folder is read")
        .map(|entry| {
            let name = entry.expect("an entry of the folder").file_name();
            name.to_string_lossy().into_owned()
        })
        .collect();
    names.sort();
    names
}

/// Copies the kept store `name` into a new temporary folder.
fn copy_of(name: &str) -> tempfile::TempDir {
    let from = data_folder().join(name);
    let to = tempfile::tempdir().expect("a temporary folder");
    for file in file_names(&from) {
        fs::copy(from.join(&file), to.path().join(&file)).expect("a file is copied");
    }
    to
}

/// The format version of a file: the four bytes after its marker of eight,
/// a `u32` in little-endian byte order.
fn version_of(path: &Path) -> u32 {
    let bytes = fs::read(path).expect("the file is read");
    u32::from_le_bytes(bytes[8..12].try_into().expect("four bytes"))
}

/// Opens the copy and compares every key, keys that are not there, and a
/// scan of the whole key range with `expected`, which is sorted by key.
fn assert_holds(folder: &Path, expected: &[(u64, &[u8])], absent: &[u64], log_records: u64) {
    assert_eq!(check(folder).expect("the folder is checked"), Vec::new());

    let store = Store::open_existing(folder).expect("the kept store opens");
    assert_eq!(store.counts().log_records_applied, log_records);
    for &(key, value) in expected {
        assert_eq!(
            store.get(&key).expect("get"),
            Some(value.to_vec()),
            "key {key}"
        );
    }
    for &key in absent {
        assert_eq!(store.get(&key).expect("get"), None, "key {key}");
    }
    let everything = Interval::new(0, u64::MAX).expect("low <= high");
    let all: Vec<(u64, Vec<u8>)> = expected
        .iter()
        .map(|&(key, value)| (key, value.to_vec()))
        .collect();
    assert_eq!(store.scan(everything).expect("scan"), all);
    store.close().expect("the store closes");

    // A save point has rewritten the folder in the formats of today.
    let store = Store::open_existing(folder).expect("the store opens again");
    assert_eq!(store.scan(everything).expect("scan"), all);
    store.close().expect("the store closes");
}

#[test]
fn the_store_in_the_formats_of_today_is_read() {
    let kept = data_folder().join(TODAY);
    assert_eq!(
        file_names(&kept),
        [
            "bucket-000001",
            "bucket-000002",
            "bucket-000003",
            "bucket-000004",
            "bucket-000005",
            "bucket-000006",
            "lock",
            "store-list",
            "store-log",
        ]
    );
    for bucket in 1..=6 {
        let path = kept.join(format!("bucket-{bucket:06}"));
        assert_eq!(version_of(&path), 3);
        // The byte after the format version is the key type: 1, `u64`.
        assert_eq!(fs::read(&path).expect("the file is read")[12], 1);
    }
    // The list names its key type too, in the byte after its version.
    assert_eq!(version_of(&kept.join("store-list")), 3);
    let list = fs::read(kept.join("store-list")).expect("the list is read");
    assert_eq!(list[12], 1);
    // The end of the list: the number of open buckets, 4, their three
    // starts, 8 bytes each, and the checksum of 4 bytes.
    let number = |at: usize| u64::from_le_bytes(list[at..at + 8].try_into().expect("8 bytes"));
    let open_buckets = list.len() - 4 - 3 * 8 - 8;
    assert_eq!(number(open_buckets), 4);
    assert_eq!(number(open_buckets + 8), 20_000);
    assert_eq!(number(open_buckets + 16), 30_000);
    assert_eq!(number(open_buckets + 24), 60_000);
    // Before it: a key type of 1 byte after the marker and the version,
    // three numbers, and six bucket files of 24 bytes each.
    assert_eq!(open_buckets, 8 + 4 + 1 + 24 + 6 * 24);
    assert_eq!(version_of(&kept.join("store-log")), 2);
    let log = fs::read(kept.join("store-log")).expect("the log is read");
    assert_eq!(log[12], 1);
    assert!(log.len() > 13, "the log holds records");

    let copy = copy_of(TODAY);
    let expected: [(u64, &[u8]); 13] = [
        (0, b"zero"),
        (11, b""),
        (5_000, b"five thousand"),
        (15_000, b"fifteen\r\nthousand"),
        (22_000, b"twenty-two thousand"),
        (25_000, b"twenty-five thousand"),
        (30_000, b"thirty thousand"),
        (35_000, b"thirty-five thousand"),
        (50_000, b"fifty thousand again"),
        (60_000, b"sixty thousand"),
        (70_000, b"seventy thousand"),
        (1 << 63, &[0x00, 0xFF, 0x0D, 0x0A]),
        (u64::MAX, b"the highest key"),
    ];
    // 10000, 20000 and 40000 were put and deleted, 99999 was deleted and
    // never put, and the others were never written. The deletes of 20000
    // and 40000 are in bucket files. The log holds five records that are in
    // no bucket file: the puts of 70000, 50000 and 35000 and the deletes of
    // 10000 and 99999.
    let absent = [1, 10_000, 20_000, 40_000, 99_999, 100_000];
    assert_holds(copy.path(), &expected, &absent, 5);

    // The save point of the close has written the list again, with the
    // same four open buckets.
    let list = fs::read(copy.path().join("store-list")).expect("the list is read");
    let number = |at: usize| u64::from_le_bytes(list[at..at + 8].try_into().expect("8 bytes"));
    let open_buckets = list.len() - 4 - 3 * 8 - 8;
    assert_eq!(number(open_buckets), 4);
    assert_eq!(number(open_buckets + 8), 20_000);
    assert_eq!(number(open_buckets + 16), 30_000);
    assert_eq!(number(open_buckets + 24), 60_000);
}

#[test]
fn the_store_in_the_formats_of_issue_111_is_read() {
    let kept = data_folder().join(ISSUE_111);
    assert_eq!(
        file_names(&kept),
        [
            "bucket-000001",
            "bucket-000002",
            "bucket-000003",
            "bucket-000004",
            "lock",
            "store-list",
            "store-log",
        ]
    );
    for bucket in 1..=4 {
        let path = kept.join(format!("bucket-{bucket:06}"));
        assert_eq!(version_of(&path), 3);
        // The byte after the format version is the key type: 1, `u64`.
        assert_eq!(fs::read(&path).expect("the file is read")[12], 1);
    }
    assert_eq!(version_of(&kept.join("store-list")), 2);
    // The log names its key type too, in the byte after its version.
    assert_eq!(version_of(&kept.join("store-log")), 2);
    let log = fs::read(kept.join("store-log")).expect("the log is read");
    assert_eq!(log[12], 1);
    assert!(log.len() > 13, "the log holds records");

    let copy = copy_of(ISSUE_111);
    let expected: [(u64, &[u8]); 9] = [
        (0, b"zero"),
        (9, b""),
        (1500, b"fifteen hundred"),
        (2500, b"twenty-five\r\nhundred"),
        (3000, b"three thousand again"),
        (5000, b"five thousand again"),
        (7000, b"seven thousand"),
        (1 << 63, &[0x00, 0xFF, 0x0D, 0x0A]),
        (u64::MAX, b"the highest key"),
    ];
    // 1000, 2000 and 4000 were put and deleted, 9999 was deleted and never
    // put, and the others were never written. The deletes of 2000 and 4000
    // are in bucket files. The log holds five records that are in no bucket
    // file: the puts of 7000, 5000 and 1500 and the deletes of 1000 and
    // 9999.
    let absent = [1, 1000, 2000, 4000, 9999, 10_000];
    assert_holds(copy.path(), &expected, &absent, 5);
}

/// A store that crashed under the code of issue 110 opens under the code of
/// today and goes on: its log of version 1 is read, and added to as it is.
#[test]
fn a_store_with_a_log_of_version_1_is_written_to_and_dropped_and_opened_again() {
    let copy = copy_of(ISSUE_110);
    let log = copy.path().join("store-log");
    assert_eq!(version_of(&log), 1);
    let kept_log = fs::read(&log).expect("the log is read");
    let everything = Interval::new(0, u64::MAX).expect("low <= high");

    let store = Store::<u64>::open_existing(copy.path()).expect("the kept store opens");
    assert_eq!(store.counts().log_records_applied, 5);
    // New writes: a new key, an old key with a new value, a delete of an
    // old key, and a key with a value of no bytes.
    store.put(800, b"eight hundred").expect("put");
    store.put(300, b"three hundred a third time").expect("put");
    store.delete(0).expect("delete");
    store.put(1 << 62, b"").expect("put");
    // No close: the four writes are in the log only, as after a crash.
    drop(store);

    // The log is still of version 1: the old records are as they were, and
    // the new ones follow them.
    assert_eq!(version_of(&log), 1);
    let log_now = fs::read(&log).expect("the log is read");
    assert!(log_now.len() > kept_log.len());
    assert_eq!(log_now[..kept_log.len()], kept_log[..]);
    assert_eq!(check(copy.path()).expect("the folder is checked"), []);

    let store = Store::open_existing(copy.path()).expect("the store opens again");
    // The five old records and the four new ones.
    assert_eq!(store.counts().log_records_applied, 9);
    let expected: [(u64, &[u8]); 10] = [
        (7, b""),
        (150, b"one fifty"),
        (250, b"two\r\nfifty"),
        (300, b"three hundred a third time"),
        (500, b"five hundred again"),
        (700, b"seven hundred"),
        (800, b"eight hundred"),
        (1 << 62, b""),
        (1 << 63, &[0x00, 0xFF, 0x0D, 0x0A]),
        (u64::MAX, b"the highest key"),
    ];
    for (key, value) in expected {
        assert_eq!(
            store.get(&key).expect("get"),
            Some(value.to_vec()),
            "key {key}"
        );
    }
    for key in [0, 1, 100, 200, 400, 999, 1000] {
        assert_eq!(store.get(&key).expect("get"), None, "key {key}");
    }
    let all: Vec<(u64, Vec<u8>)> = expected
        .iter()
        .map(|&(key, value)| (key, value.to_vec()))
        .collect();
    assert_eq!(store.scan(everything).expect("scan"), all);

    // A close is a save point, which starts the log again: as version 2,
    // with the key type `u64` and no record.
    store.close().expect("the store closes");
    assert_eq!(version_of(&log), 2);
    let log_now = fs::read(&log).expect("the log is read");
    assert_eq!(log_now.len(), 13);
    assert_eq!(log_now[12], 1);
    let store = Store::open_existing(copy.path()).expect("the store opens a third time");
    assert_eq!(store.counts().log_records_applied, 0);
    assert_eq!(store.scan(everything).expect("scan"), all);
    store.close().expect("the store closes");
}

#[test]
fn the_store_in_the_formats_of_issue_110_is_read() {
    let kept = data_folder().join(ISSUE_110);
    assert_eq!(
        file_names(&kept),
        [
            "bucket-000001",
            "bucket-000002",
            "bucket-000003",
            "bucket-000004",
            "lock",
            "store-list",
            "store-log",
        ]
    );
    for bucket in 1..=4 {
        let path = kept.join(format!("bucket-{bucket:06}"));
        assert_eq!(version_of(&path), 3);
        // The byte after the format version is the key type: 1, `u64`.
        assert_eq!(fs::read(&path).expect("the file is read")[12], 1);
    }
    assert_eq!(version_of(&kept.join("store-list")), 2);
    assert_eq!(version_of(&kept.join("store-log")), 1);

    let copy = copy_of(ISSUE_110);
    let expected: [(u64, &[u8]); 9] = [
        (0, b"zero"),
        (7, b""),
        (150, b"one fifty"),
        (250, b"two\r\nfifty"),
        (300, b"three hundred again"),
        (500, b"five hundred again"),
        (700, b"seven hundred"),
        (1 << 63, &[0x00, 0xFF, 0x0D, 0x0A]),
        (u64::MAX, b"the highest key"),
    ];
    // 100, 200 and 400 were put and deleted, 999 was deleted and never put,
    // and the others were never written. The deletes of 200 and 400 are in
    // bucket files. The log holds five records that are in no bucket file:
    // the puts of 700, 500 and 150 and the deletes of 100 and 999.
    assert_holds(copy.path(), &expected, &[1, 100, 200, 400, 999, 1000], 5);
}

#[test]
fn the_store_in_the_formats_of_issue_47_is_read() {
    let kept = data_folder().join(ISSUE_47);
    assert_eq!(
        file_names(&kept),
        [
            "bucket-000001",
            "bucket-000002",
            "bucket-000003",
            "bucket-000004",
            "lock",
            "store-list",
            "store-log",
        ]
    );
    for bucket in 1..=4 {
        assert_eq!(version_of(&kept.join(format!("bucket-{bucket:06}"))), 2);
    }
    assert_eq!(version_of(&kept.join("store-list")), 2);
    assert_eq!(version_of(&kept.join("store-log")), 1);

    let copy = copy_of(ISSUE_47);
    let expected: [(u64, &[u8]); 9] = [
        (0, b"zero"),
        (5, b""),
        (15, &[0x00, 0xFF, 0x0D, 0x0A]),
        (25, b"twenty\r\nfive"),
        (30, b"thirty again"),
        (50, b"fifty"),
        (60, b"sixty again"),
        (70, b"seventy"),
        (u64::MAX, b"the highest key"),
    ];
    // 10, 20 and 40 were put and deleted, 99 was deleted and never put, and
    // the others were never written. The deletes of 20 and 40 are in bucket
    // files. The log holds five records that are in no bucket file: the
    // puts of 70, 60 and 15 and the deletes of 10 and 99.
    assert_holds(copy.path(), &expected, &[1, 10, 20, 40, 99, 1 << 63], 5);
}

#[test]
fn the_store_in_the_formats_of_milestone_1_is_read() {
    let kept = data_folder().join(MILESTONE_1);
    assert_eq!(
        file_names(&kept),
        [
            "bucket-000001",
            "bucket-000002",
            "bucket-000003",
            "store-list"
        ]
    );
    for bucket in 1..=3 {
        assert_eq!(version_of(&kept.join(format!("bucket-{bucket:06}"))), 1);
    }
    assert_eq!(version_of(&kept.join("store-list")), 2);

    let copy = copy_of(MILESTONE_1);
    let expected: [(u64, &[u8]); 9] = [
        (1, b"one"),
        (2, b"two again"),
        (3, b"three"),
        (4, b"four\r\n"),
        (100, b""),
        (999, b"nine nine nine"),
        (1000, b"thousand"),
        (1 << 63, &[0x00, 0xFF, 0x0D, 0x0A]),
        (u64::MAX, b"the highest key"),
    ];
    // Milestone 1 had no delete: every entry is a put.
    assert_holds(copy.path(), &expected, &[0, 5, 101, 998, 1001], 0);
}

/// Git must change no byte of a kept store on any system: no line ending
/// is converted when the files are checked out.
#[test]
fn git_is_told_that_the_kept_stores_are_binary() {
    let attributes = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join(".gitattributes");
    let text = fs::read_to_string(attributes).expect("the file .gitattributes is read");
    assert!(
        text.lines().any(|line| line == "e2e/tests/data/** binary"),
        "{text}"
    );
}
