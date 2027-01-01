//! The portable store across a clean close: keys are written, the store is
//! closed and opened again, and everything is read back with `get` and
//! `scan`. Then more keys are written and some are overwritten, the store is
//! closed and opened once more, and all of it is checked against a sorted map
//! kept beside the store. At the end a damaged list is refused.
//!
//! A second test reads the bytes of the list of a store with several open
//! buckets: it is of version 3 and names the key type `u64`. With the key
//! type changed to text, and a checksum that matches, the list is refused
//! and nothing in the folder is changed; the check of the folder then reads
//! it as a store of text keys and reports the files of `u64` keys.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use pli_engine::{crc32, KeyType};
use pli_local::{Error, Interval, Options, Problem, Store, StoreListError};

/// Not a divisor of the number of puts of either round, so each close writes
/// an open bucket that is partly filled.
const BUCKET_CAPACITY: usize = 16;
const FIRST_KEYS: u64 = 300;
const MORE_KEYS: u64 = 150;

/// The name of the file `close` writes the list of the store's state to.
const LIST: &str = "store-list";

/// The `position`-th key of a round: a fixed order that is not sorted. 7
/// shares no factor with 300 or 150, so every key of the round comes once.
fn mixed(position: u64, keys: u64) -> u64 {
    (position * 7 + 3) % keys
}

fn value_of(key: u64, round: u32) -> Vec<u8> {
    format!("key {key}, round {round}").into_bytes()
}

fn options() -> Options {
    Options {
        bucket_capacity: BUCKET_CAPACITY,
        // One open bucket: the buckets fill one after the other.
        max_open_buckets: 1,
        ..Options::default()
    }
}

fn range(low: u64, high: u64) -> Interval {
    Interval::new(low, high).expect("low <= high")
}

/// Checks the store against the map: every key with `get`, keys that were
/// never put, a scan of everything and scans of narrow ranges.
fn check(store: &Store, expected: &BTreeMap<u64, Vec<u8>>) {
    for (&key, value) in expected {
        assert_eq!(store.get(&key).expect("get"), Some(value.clone()), "{key}");
    }
    // The keys are multiples of 3: the keys between them were never put.
    for key in (0..2_000u64).filter(|key| key % 3 != 0).step_by(11) {
        assert_eq!(store.get(&key).expect("get"), None, "key {key}");
    }

    let all: Vec<(u64, Vec<u8>)> = expected.iter().map(|(&k, v)| (k, v.clone())).collect();
    assert_eq!(store.scan(range(0, u64::MAX)).expect("scan"), all);
    for low in (0..2_000u64).step_by(271) {
        let high = low + 150;
        let part: Vec<(u64, Vec<u8>)> = expected
            .range(low..=high)
            .map(|(&k, v)| (k, v.clone()))
            .collect();
        assert_eq!(store.scan(range(low, high)).expect("scan"), part);
    }
}

/// The name and the bytes of every file in the folder, beside the file
/// `lock`: it holds no data, and on Windows it cannot be read while a store
/// holds the lock on it.
fn contents(folder: &Path) -> BTreeMap<String, Vec<u8>> {
    fs::read_dir(folder)
        .expect("read the folder")
        .map(|entry| entry.expect("a folder entry"))
        .filter(|entry| entry.file_name() != "lock")
        .map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            (name, fs::read(entry.path()).expect("read the file"))
        })
        .collect()
}

#[test]
fn the_data_is_there_after_close_and_open_and_a_damaged_list_is_refused() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("store");
    let mut expected: BTreeMap<u64, Vec<u8>> = BTreeMap::new();

    // Round 1: write keys and close.
    let store = Store::open_with(&path, options()).expect("open a new store");
    for position in 0..FIRST_KEYS {
        let key = mixed(position, FIRST_KEYS) * 3;
        store.put(key, &value_of(key, 1)).expect("put");
        expected.insert(key, value_of(key, 1));
    }
    assert_eq!(expected.len(), FIRST_KEYS as usize);
    store.close().expect("close");

    // 300 entries in buckets of 16: 18 full buckets, one bucket with the
    // last 12 entries, the list, and the log, which is empty after a close:
    // the 13 bytes of its header.
    let files = contents(&path);
    assert_eq!(files.len(), 21);
    assert!(files.contains_key(LIST));
    assert_eq!(files["store-log"].len(), 13);
    assert_eq!(
        files.keys().filter(|n| n.starts_with("bucket-")).count(),
        19
    );

    // Reopen and read everything back.
    let store = Store::open_with(&path, options()).expect("open the closed store");
    check(&store, &expected);

    // Round 2: write new keys, overwrite every fourth old key, and close.
    for position in 0..MORE_KEYS {
        let key = (FIRST_KEYS + mixed(position, MORE_KEYS)) * 3;
        store.put(key, &value_of(key, 2)).expect("put");
        expected.insert(key, value_of(key, 2));
    }
    for position in (0..FIRST_KEYS).step_by(4) {
        let key = mixed(position, FIRST_KEYS) * 3;
        store.put(key, &value_of(key, 2)).expect("put");
        expected.insert(key, value_of(key, 2));
    }
    assert_eq!(expected.len(), (FIRST_KEYS + MORE_KEYS) as usize);
    check(&store, &expected);
    store.close().expect("close");

    // Reopen again, with the default options this time, and check all of it.
    let store = Store::open(&path).expect("open the closed store again");
    check(&store, &expected);

    // A value put now is newer than every value written before the reopens.
    store.put(0, b"newest").expect("put");
    expected.insert(0, b"newest".to_vec());
    check(&store, &expected);
    store.close().expect("close");

    // A damaged list is refused, and nothing in the folder is changed.
    let list = path.join(LIST);
    let good = fs::read(&list).expect("read the list");
    let mut damaged = good.clone();
    let middle = damaged.len() / 2;
    damaged[middle] ^= 0x40;
    fs::write(&list, &damaged).expect("damage the list");
    let before = contents(&path);
    assert!(matches!(
        Store::<u64>::open(&path),
        Err(Error::StoreList(_))
    ));
    assert_eq!(contents(&path), before, "open changed the folder");

    // So is a list that is cut short.
    fs::write(&list, &good[..good.len() - 1]).expect("cut the list");
    assert!(matches!(
        Store::<u64>::open(&path),
        Err(Error::StoreList(_))
    ));

    // With the list as it was written, the store opens again.
    fs::write(&list, &good).expect("restore the list");
    let store = Store::open(&path).expect("open with the good list");
    check(&store, &expected);
    store.close().expect("close");
}

/// The `u64` in the eight bytes at `at`, in little-endian byte order.
fn number_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().expect("eight bytes"))
}

/// The error of a store that must not open.
fn refused(opened: Result<Store, Error>) -> Error {
    match opened {
        Ok(_) => panic!("the store opened with a list of text keys"),
        Err(error) => error,
    }
}

#[test]
fn the_list_names_the_key_type_u64_and_a_list_of_text_keys_is_refused() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("store");
    let options = Options {
        bucket_capacity: BUCKET_CAPACITY,
        max_open_buckets: 4,
        ..Options::default()
    };
    let mut expected: BTreeMap<u64, Vec<u8>> = BTreeMap::new();

    // Fill a store with four open buckets and close it.
    let store = Store::open_with(&path, options).expect("open a new store");
    for position in 0..FIRST_KEYS {
        let key = mixed(position, FIRST_KEYS) * 3;
        store.put(key, &value_of(key, 1)).expect("put");
        expected.insert(key, value_of(key, 1));
    }
    assert_eq!(store.stats().expect("stats").open_buckets, 4);
    store.close().expect("close");

    // The list: the marker, the version 3, and the key type in the byte
    // after it, which is the tag of `u64`.
    let list = path.join(LIST);
    let good = fs::read(&list).expect("read the list");
    assert_eq!(good[..8], *b"PLISTORE");
    assert_eq!(good[8..12], 3u32.to_le_bytes());
    assert_eq!(good[12], KeyType::U64.tag());
    // After three numbers of 8 bytes, the third of which is the number of
    // bucket files, come the bucket files, 24 bytes each with `u64` keys.
    // Then the number of open buckets, 4, their three starts in ascending
    // order, 8 bytes each, and the checksum of every byte before it.
    let bucket_files = number_at(&good, 29);
    let named = contents(&path)
        .keys()
        .filter(|name| name.starts_with("bucket-"))
        .count();
    assert_eq!(bucket_files, named as u64);
    let open_buckets = 37 + named * 24;
    assert_eq!(number_at(&good, open_buckets), 4);
    let starts: Vec<u64> = (1..4)
        .map(|start| number_at(&good, open_buckets + start * 8))
        .collect();
    assert!(starts[0] < starts[1] && starts[1] < starts[2], "{starts:?}");
    let content = open_buckets + 4 * 8;
    assert_eq!(good.len(), content + 4);
    assert_eq!(good[content..], crc32(&good[..content]).to_le_bytes());

    // The store opens again and finds every key.
    let store = Store::open_with(&path, options).expect("open the closed store");
    assert_eq!(store.stats().expect("stats").open_buckets, 4);
    check(&store, &expected);
    drop(store);

    // The key type changed to text, with the right checksum at the end: the
    // list is whole, and it is the list of a store of text keys.
    let mut of_text = good.clone();
    of_text[12] = KeyType::Text.tag();
    let checksum = crc32(&of_text[..content]);
    of_text[content..].copy_from_slice(&checksum.to_le_bytes());
    fs::write(&list, &of_text).expect("write the list of text keys");
    let before = contents(&path);

    let wrong = StoreListError::WrongKeyType {
        file: KeyType::Text,
        expected: KeyType::U64,
    };
    let message = "the list holds keys of the type text, and keys of the type u64 were expected";
    assert_eq!(wrong.to_string(), message);
    for opened in [
        Store::open(&path),
        Store::open_with(&path, options),
        Store::open_existing(&path),
    ] {
        let error = refused(opened);
        assert!(
            matches!(error, Error::StoreList(found) if found == wrong),
            "{error:?}"
        );
        assert_eq!(error.to_string().lines().count(), 1, "{error}");
        assert!(error.to_string().ends_with(message), "{error}");
        assert_eq!(contents(&path), before, "open changed the folder");
    }
    // The check of a folder takes the key type of the store from the list,
    // so it reads this folder as a store of text keys. The list, whose keys
    // are the bytes of `u64` keys, ends too early when they are read as
    // text, and every bucket file and the log are of another key type than
    // the list names: each is reported by its name, with both key types.
    assert_eq!(pli_local::key_type(&path).expect("key type"), KeyType::Text);
    let mut problems = vec![Problem::CutShort {
        file: LIST.to_string(),
    }];
    for name in before.keys().filter(|name| name.starts_with("bucket-")) {
        problems.push(Problem::Unusable {
            file: name.clone(),
            reason: "the bucket file holds keys of the type u64, \
                     and keys of the type text were expected"
                .to_string(),
        });
    }
    problems.push(Problem::Unusable {
        file: "store-log".to_string(),
        reason: "the log file holds keys of the type u64, \
                 and keys of the type text were expected"
            .to_string(),
    });
    assert!(problems.len() > 3, "{problems:?}");
    assert_eq!(pli_local::check(&path).expect("check"), problems);
    assert_eq!(contents(&path), before, "the check changed the folder");

    // A byte that is the tag of no key type is refused too.
    let mut unknown = good.clone();
    unknown[12] = 9;
    let checksum = crc32(&unknown[..content]);
    unknown[content..].copy_from_slice(&checksum.to_le_bytes());
    fs::write(&list, &unknown).expect("write the list of an unknown key type");
    let before = contents(&path);
    let error = refused(Store::open(&path));
    assert!(
        matches!(error, Error::StoreList(StoreListError::UnknownKeyType(9))),
        "{error:?}"
    );
    assert_eq!(contents(&path), before, "open changed the folder");

    // With the list as it was written, the store opens again.
    fs::write(&list, &good).expect("restore the list");
    let store = Store::open(&path).expect("open with the good list");
    check(&store, &expected);
    store.close().expect("close");
}
