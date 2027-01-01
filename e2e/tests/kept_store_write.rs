//! Writes the kept stores, the store folders under `e2e/tests/data/` that
//! `kept_store.rs` reads. The test here is ignored in normal runs: a kept
//! store is written once, committed, and never written again.
//!
//! # How to run it
//!
//! ```text
//! cargo test -p pli-e2e --test kept_store_write -- --ignored
//! ```
//!
//! It writes every kept store whose folder is missing, and leaves a folder
//! that is already there as it is: it never writes into one. So it is run
//! only when a format has changed and a new kept store is added here, next
//! to the old ones: see the rule in `docs/file-formats.md`. The new folder
//! is then committed with its content written out in `kept_store.rs`.
//!
//! This is the one test that writes into the repository, and only when it
//! is asked for by name.

use std::fs;
use std::path::Path;

use pli_engine::crc32;
use pli_local::{Options, Store};

/// The folder of the kept stores in the repository.
fn data_folder() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("data")
}

/// Writes the kept store `name` with `write`, unless its folder is there:
/// a kept store is never written again.
fn write_once(name: &str, write: fn(&Path)) {
    let folder = data_folder().join(name);
    if folder.exists() {
        println!("kept as it is: {}", folder.display());
        return;
    }
    fs::create_dir_all(&folder).expect("the folder is created");
    write(&folder);
    println!("written: {}", folder.display());
}

/// The store in the formats of issue 47: bucket files of version 2 with
/// puts and deletes, a list of version 2, and a log of version 1 with
/// writes that are in no bucket file. It was written by the store itself,
/// as it was then. The store of today writes bucket files of version 3, so
/// this function does not give that folder any more; the folder is there
/// and is never written again.
fn write_the_store_of_issue_47(folder: &Path) {
    let options = Options {
        bucket_capacity: 4,
        max_open_buckets: 2,
        ..Options::default()
    };

    let store = Store::open_with(folder, options).expect("the store opens");
    // The first bucket fills and becomes `bucket-000001`. Its range is
    // split at 30: one open bucket owns 0 to 29, the other 30 and above.
    store.put(10, b"ten").expect("put");
    store.put(20, b"twenty").expect("put");
    store.put(30, b"thirty").expect("put");
    store.put(40, b"forty").expect("put");
    store.delete(20).expect("delete");
    store.put(30, b"thirty again").expect("put");
    store.put(5, b"").expect("put");
    store.put(u64::MAX, b"the highest key").expect("put");
    store.put(0, b"zero").expect("put");
    store.delete(40).expect("delete");
    // The lower bucket fills: `bucket-000002`, with the delete of 20.
    store.put(25, b"twenty\r\nfive").expect("put");
    // The upper bucket fills: `bucket-000003`, with the delete of 40.
    store.put(50, b"fifty").expect("put");
    store.put(60, b"sixty").expect("put");
    // The save point writes `bucket-000004` and the list.
    store.close().expect("the store closes");

    let store = Store::<u64>::open_with(folder, options).expect("the store opens again");
    store.put(70, b"seventy").expect("put");
    store.delete(10).expect("delete");
    store.put(60, b"sixty again").expect("put");
    store.delete(99).expect("delete");
    store.put(15, &[0x00, 0xFF, 0x0D, 0x0A]).expect("put");
    // No bucket is full, so these five writes are in the log only. A drop
    // makes no save point: the folder is as a crash leaves it.
    drop(store);
}

/// The store in the formats of issue 110: bucket files of version 3, which
/// name the key type `u64`, with puts and deletes, a list of version 2, and
/// a log of version 1 with writes that are in no bucket file. It was
/// written by the store itself, as it was then. The store of today writes
/// its log as version 2, so this function does not give that folder any
/// more; the folder is there and is never written again.
fn write_the_store_of_issue_110(folder: &Path) {
    let options = Options {
        bucket_capacity: 4,
        max_open_buckets: 2,
        ..Options::default()
    };

    let store = Store::open_with(folder, options).expect("the store opens");
    // The first bucket fills and becomes `bucket-000001`. Its range is
    // split at 300: one open bucket owns 0 to 299, the other 300 and above.
    store.put(100, b"one hundred").expect("put");
    store.put(200, b"two hundred").expect("put");
    store.put(300, b"three hundred").expect("put");
    store.put(400, b"four hundred").expect("put");
    store.delete(200).expect("delete");
    store.put(300, b"three hundred again").expect("put");
    store.put(7, b"").expect("put");
    store.put(u64::MAX, b"the highest key").expect("put");
    store.put(0, b"zero").expect("put");
    store.delete(400).expect("delete");
    // The lower bucket fills: `bucket-000002`, with the delete of 200.
    store.put(250, b"two\r\nfifty").expect("put");
    // The upper bucket fills: `bucket-000003`, with the delete of 400.
    store.put(500, b"five hundred").expect("put");
    store.put(1 << 63, &[0x00, 0xFF, 0x0D, 0x0A]).expect("put");
    // The save point writes `bucket-000004` and the list.
    store.close().expect("the store closes");

    let store = Store::<u64>::open_with(folder, options).expect("the store opens again");
    store.put(700, b"seven hundred").expect("put");
    store.delete(100).expect("delete");
    store.put(500, b"five hundred again").expect("put");
    store.delete(999).expect("delete");
    store.put(150, b"one fifty").expect("put");
    // No bucket is full, so these five writes are in the log only. A drop
    // makes no save point: the folder is as a crash leaves it.
    drop(store);
}

/// The store in the formats of issue 111: bucket files of version 3, which
/// name the key type `u64`, with puts and deletes, a list of version 2, and
/// a log of version 2, which names the key type `u64` too, with writes that
/// are in no bucket file. It was written by the store itself, as it was
/// then. The store of today writes its list as version 3, so this function
/// does not give that folder any more; the folder is there and is never
/// written again.
fn write_the_store_of_issue_111(folder: &Path) {
    let options = Options {
        bucket_capacity: 4,
        max_open_buckets: 2,
        ..Options::default()
    };

    let store = Store::open_with(folder, options).expect("the store opens");
    // The first bucket fills and becomes `bucket-000001`. Its range is
    // split at 3000: one open bucket owns 0 to 2999, the other 3000 and
    // above.
    store.put(1000, b"one thousand").expect("put");
    store.put(2000, b"two thousand").expect("put");
    store.put(3000, b"three thousand").expect("put");
    store.put(4000, b"four thousand").expect("put");
    store.delete(2000).expect("delete");
    store.put(3000, b"three thousand again").expect("put");
    store.put(9, b"").expect("put");
    store.put(u64::MAX, b"the highest key").expect("put");
    store.put(0, b"zero").expect("put");
    store.delete(4000).expect("delete");
    // The lower bucket fills: `bucket-000002`, with the delete of 2000.
    store.put(2500, b"twenty-five\r\nhundred").expect("put");
    // The upper bucket fills: `bucket-000003`, with the delete of 4000.
    store.put(5000, b"five thousand").expect("put");
    store.put(1 << 63, &[0x00, 0xFF, 0x0D, 0x0A]).expect("put");
    // The save point writes `bucket-000004` and the list.
    store.close().expect("the store closes");

    let store = Store::<u64>::open_with(folder, options).expect("the store opens again");
    store.put(7000, b"seven thousand").expect("put");
    store.delete(1000).expect("delete");
    store.put(5000, b"five thousand again").expect("put");
    store.delete(9999).expect("delete");
    store.put(1500, b"fifteen hundred").expect("put");
    // No bucket is full, so these five writes are in the log only. A drop
    // makes no save point: the folder is as a crash leaves it.
    drop(store);
}

/// The store of today's formats: bucket files of version 3, which name the
/// key type `u64`, with puts and deletes, a list of version 3, which names
/// the key type `u64` too and holds the starts of four open buckets, and a
/// log of version 2, which names the key type as well, with writes that are
/// in no bucket file. It is written by the store itself.
fn write_the_store_of_today(folder: &Path) {
    let options = Options {
        bucket_capacity: 4,
        max_open_buckets: 4,
        ..Options::default()
    };

    let store = Store::open_with(folder, options).expect("the store opens");
    // The first bucket fills and becomes `bucket-000001`. Its range is
    // split at 30000: one open bucket owns 0 to 29999, the other 30000 and
    // above.
    store.put(10_000, b"ten thousand").expect("put");
    store.put(20_000, b"twenty thousand").expect("put");
    store.put(30_000, b"thirty thousand").expect("put");
    store.put(40_000, b"forty thousand").expect("put");
    // The lower bucket fills: `bucket-000002`, with the delete of 20000.
    // Its range is split at 20000: there are three open buckets.
    store.put(5_000, b"five thousand").expect("put");
    store.put(15_000, b"fifteen\r\nthousand").expect("put");
    store.delete(20_000).expect("delete");
    store.put(25_000, b"twenty-five thousand").expect("put");
    // The upper bucket fills: `bucket-000003`, with the delete of 40000.
    // Its range is split at 60000: there are four open buckets, with the
    // starts 20000, 30000 and 60000.
    store.put(50_000, b"fifty thousand").expect("put");
    store.put(60_000, b"sixty thousand").expect("put");
    store.delete(40_000).expect("delete");
    store.put(u64::MAX, b"the highest key").expect("put");
    // Entries for three of the four open buckets: the one that owns 30000
    // to 59999 stays empty.
    store.put(0, b"zero").expect("put");
    store.put(11, b"").expect("put");
    store.put(22_000, b"twenty-two thousand").expect("put");
    store.put(1 << 63, &[0x00, 0xFF, 0x0D, 0x0A]).expect("put");
    // The save point writes `bucket-000004`, `bucket-000005` and
    // `bucket-000006`, one for each open bucket that holds entries, and
    // the list.
    store.close().expect("the store closes");

    let store = Store::<u64>::open_with(folder, options).expect("the store opens again");
    store.put(70_000, b"seventy thousand").expect("put");
    store.delete(10_000).expect("delete");
    store.put(50_000, b"fifty thousand again").expect("put");
    store.delete(99_999).expect("delete");
    store.put(35_000, b"thirty-five thousand").expect("put");
    // No bucket is full, so these five writes are in the log only. A drop
    // makes no save point: the folder is as a crash leaves it.
    drop(store);
}

/// A bucket file of version 1, laid out by hand after the description in
/// `engine/src/bucket_file.rs`. An entry is key, sequence number and value.
fn bucket_file_version_1(entries: &[(u64, u64, &[u8])]) -> Vec<u8> {
    let mut bytes = b"PLIBUCKT".to_vec();
    bytes.extend_from_slice(&1u32.to_le_bytes());
    bytes.extend_from_slice(&(entries.len() as u64).to_le_bytes());
    for &(key, sequence, value) in entries {
        bytes.extend_from_slice(&key.to_le_bytes());
        bytes.extend_from_slice(&sequence.to_le_bytes());
        bytes.extend_from_slice(&(value.len() as u64).to_le_bytes());
        bytes.extend_from_slice(value);
    }
    let checksum = crc32(&bytes);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    bytes
}

/// The store in the formats of milestone 1: bucket files of version 1 and
/// a list of version 2, with no log and no file `lock`. The code of today
/// writes none of these bucket files, so the bytes are laid out by hand.
fn write_the_store_of_milestone_1(folder: &Path) {
    let highest_bit = 1u64 << 63;
    let buckets: [&[(u64, u64, &[u8])]; 3] = [
        &[
            (1, 1, b"one"),
            (2, 2, b"two"),
            (3, 3, b"three"),
            (4, 4, b"four\r\n"),
        ],
        &[
            (2, 5, b"two again"),
            (100, 6, b""),
            (999, 7, b"nine nine nine"),
        ],
        &[
            (1000, 8, b"thousand"),
            (u64::MAX, 9, b"the highest key"),
            (highest_bit, 10, &[0x00, 0xFF, 0x0D, 0x0A]),
        ],
    ];
    for (index, entries) in buckets.iter().enumerate() {
        let name = format!("bucket-{:06}", index + 1);
        fs::write(folder.join(name), bucket_file_version_1(entries)).expect("a bucket file");
    }

    // The list of version 2, after the description in
    // `local/src/store_list.rs`.
    let mut list = b"PLISTORE".to_vec();
    list.extend_from_slice(&2u32.to_le_bytes());
    // The next bucket id and the next sequence number.
    list.extend_from_slice(&4u64.to_le_bytes());
    list.extend_from_slice(&11u64.to_le_bytes());
    // The bucket files: id, lowest key, highest key.
    let files: [(u64, u64, u64); 3] = [(1, 1, 4), (2, 2, 999), (3, 1000, u64::MAX)];
    list.extend_from_slice(&(files.len() as u64).to_le_bytes());
    for (id, low, high) in files {
        list.extend_from_slice(&id.to_le_bytes());
        list.extend_from_slice(&low.to_le_bytes());
        list.extend_from_slice(&high.to_le_bytes());
    }
    // The owned ranges of two open buckets.
    let ranges: [(u64, u64); 2] = [(0, 999), (1000, u64::MAX)];
    list.extend_from_slice(&(ranges.len() as u64).to_le_bytes());
    for (low, high) in ranges {
        list.extend_from_slice(&low.to_le_bytes());
        list.extend_from_slice(&high.to_le_bytes());
    }
    let checksum = crc32(&list);
    list.extend_from_slice(&checksum.to_le_bytes());
    fs::write(folder.join("store-list"), list).expect("the list");
}

/// Writes the kept stores into `e2e/tests/data/`. See the top of this file
/// for how to run it, and when.
#[test]
#[ignore = "writes into the repository: run it by name to add a kept store"]
fn write_the_kept_stores() {
    write_once("store-bucket-3-list-3-log-2", write_the_store_of_today);
    write_once("store-bucket-3-list-2-log-2", write_the_store_of_issue_111);
    write_once("store-bucket-3-list-2-log-1", write_the_store_of_issue_110);
    write_once("store-bucket-2-list-2-log-1", write_the_store_of_issue_47);
    write_once("store-bucket-1-list-2", write_the_store_of_milestone_1);
}
