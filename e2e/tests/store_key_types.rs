//! The portable store with each key type that is not `u64`: a store of text
//! keys, one of floating-point keys and one of signed whole numbers, each
//! with a small bucket capacity and several open buckets, runs some
//! thousands of puts, deletes and puts again from a fixed seed, checked
//! against a sorted map kept beside it: `get` for every key, and scans of
//! ranges from the seed. It is checked again after the store is dropped
//! without a close and opened again, and again after a close and a reopen.
//!
//! Then the folder is opened as a store of `u64` keys, with each function
//! that opens a store. Each fails with `Error::WrongKeyType`, which holds
//! the key type of the store and `u64`, and no file of the folder has
//! changed.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use pli_local::{Error, FloatKey, Interval, Key, KeyType, Options, Store};

const BUCKET_CAPACITY: usize = 8;
const MAX_OPEN_BUCKETS: usize = 4;
/// Few keys and many operations, so every key is put, deleted and put again.
const KEYS: usize = 400;
/// The operations before each check. Not a multiple of the bucket capacity,
/// so the open buckets hold entries when the store is dropped.
const OPERATIONS: usize = 2_001;
const SCANS: usize = 60;
const SEED: u64 = 124;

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

fn options() -> Options {
    Options {
        bucket_capacity: BUCKET_CAPACITY,
        max_open_buckets: MAX_OPEN_BUCKETS,
        ..Options::default()
    }
}

/// The name and the bytes of every file in the folder, sorted by name. It
/// is called only while no store is open on the folder.
fn contents(folder: &Path) -> BTreeMap<String, Vec<u8>> {
    fs::read_dir(folder)
        .expect("the folder is read")
        .map(|entry| {
            let entry = entry.expect("an entry of the folder");
            let name = entry.file_name().to_string_lossy().into_owned();
            (name, fs::read(entry.path()).expect("the file is read"))
        })
        .collect()
}

/// How many bucket files the folder holds. It reads the names only: this is
/// asked while the store is open, and on Windows the file `lock` cannot be
/// read while the store holds the lock on it.
fn bucket_files(folder: &Path) -> usize {
    fs::read_dir(folder)
        .expect("the folder is read")
        .map(|entry| entry.expect("an entry of the folder").file_name())
        .filter(|name| name.to_string_lossy().starts_with("bucket-"))
        .count()
}

/// Runs puts, deletes and puts again on keys of `keys` from the seed, on
/// the store and on the map: of every ten operations about three are
/// deletes. Returns how many puts and how many deletes there were.
fn write<K: Key>(
    store: &Store<K>,
    expected: &mut BTreeMap<K, Vec<u8>>,
    keys: &[K],
    numbers: &mut Numbers,
) -> (usize, usize) {
    let (mut puts, mut deletes) = (0, 0);
    for operation in 0..OPERATIONS {
        let key = keys[numbers.below(keys.len() as u64) as usize].clone();
        if numbers.below(10) < 3 {
            store.delete(key.clone()).expect("delete");
            expected.remove(&key);
            deletes += 1;
        } else {
            let value = format!("{} at {operation} of {}", key.to_text(), numbers.0);
            store.put(key.clone(), value.as_bytes()).expect("put");
            expected.insert(key, value.into_bytes());
            puts += 1;
        }
    }
    (puts, deletes)
}

/// Compares the store with the map: `get` for every key of `keys`, a scan
/// of every key, and scans of ranges from the seed, whose ends are keys
/// that were put, keys that never were and keys that are deleted.
fn check<K: Key>(
    store: &Store<K>,
    expected: &BTreeMap<K, Vec<u8>>,
    keys: &[K],
    numbers: &mut Numbers,
) {
    for key in keys {
        assert_eq!(
            store.get(key).expect("get"),
            expected.get(key).cloned(),
            "{key:?}"
        );
    }
    let mut sorted = keys.to_vec();
    sorted.sort();
    let everything = Interval::new(sorted[0].clone(), sorted[sorted.len() - 1].clone())
        .expect("the lowest key is not above the highest");
    let all: Vec<(K, Vec<u8>)> = expected.clone().into_iter().collect();
    assert_eq!(store.scan(everything).expect("scan"), all);
    for _ in 0..SCANS {
        let one = &keys[numbers.below(keys.len() as u64) as usize];
        let other = &keys[numbers.below(keys.len() as u64) as usize];
        let (low, high) = if one <= other {
            (one, other)
        } else {
            (other, one)
        };
        let range = Interval::new(low.clone(), high.clone()).expect("low is not above high");
        let inside: Vec<(K, Vec<u8>)> = expected
            .range(low.clone()..=high.clone())
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        assert_eq!(store.scan(range).expect("scan"), inside, "{low:?} {high:?}");
    }
}

/// The error of a store that must not open.
fn refused<K: Key>(opened: Result<Store<K>, Error>) -> Error {
    match opened {
        Ok(_) => panic!("the store opened with another key type"),
        Err(error) => error,
    }
}

/// The whole scenario for a store of `K` keys. `keys` holds every key the
/// store is given, each once, and the first of them are never put.
fn a_store_of<K: Key>(keys: &[K]) {
    assert_eq!(keys.len(), KEYS);
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path();
    let mut numbers = Numbers(SEED);
    let mut expected = BTreeMap::new();
    // The keys that are written. The others are only looked for.
    let written = &keys[KEYS / 8..];

    let store = Store::<K>::open_with(path, options()).expect("open");
    let (puts, deletes) = write(&store, &mut expected, written, &mut numbers);
    assert!(puts > 1_000 && deletes > 400, "{puts} {deletes}");
    assert!(!expected.is_empty() && expected.len() < written.len());
    check(&store, &expected, keys, &mut numbers);
    let stats = store.stats().expect("stats");
    assert_eq!(stats.open_buckets, MAX_OPEN_BUCKETS as u64);
    assert!(stats.bucket_files > 200, "{stats:?}");
    assert!(stats.entries_in_memory > 0, "{stats:?}");
    assert_eq!(stats.next_sequence, OPERATIONS as u64 + 1);

    // Dropped without a close, which is what a crash of the program leaves:
    // the store comes back from its log.
    drop(store);
    let store = Store::<K>::open_with(path, options()).expect("open after a drop");
    assert_eq!(store.counts().log_records_applied, OPERATIONS as u64);
    assert_eq!(store.stats().expect("stats"), stats);
    check(&store, &expected, keys, &mut numbers);

    // More writes, a close, and the store comes back from its list.
    write(&store, &mut expected, written, &mut numbers);
    check(&store, &expected, keys, &mut numbers);
    store.close().expect("close");
    let store = Store::<K>::open_existing_with(path, options()).expect("open after a close");
    assert_eq!(store.counts().log_records_applied, 0);
    let stats = store.stats().expect("stats");
    assert_eq!(stats.open_buckets, MAX_OPEN_BUCKETS as u64);
    assert_eq!(stats.entries_in_memory, 0);
    assert_eq!(stats.next_sequence, 2 * OPERATIONS as u64 + 1);
    assert_eq!(stats.bucket_files, bucket_files(path) as u64);
    check(&store, &expected, keys, &mut numbers);
    // Once more with writes that are only in the log.
    write(&store, &mut expected, written, &mut numbers);
    drop(store);

    // The folder holds a store of `K` keys, with a list and a log that
    // holds records: it does not open as a store of `u64` keys.
    let before = contents(path);
    assert!(before.contains_key("store-list") && before.contains_key("store-log"));
    let message = format!(
        "the store holds keys of the type {}, and it was opened as a store of keys of the \
         type u64",
        K::TYPE.name()
    );
    for opened in [
        Store::<u64>::open(path),
        Store::open_with(path, options()),
        Store::open_existing(path),
        Store::open_existing_with(path, options()),
    ] {
        let error = refused(opened);
        assert!(
            matches!(
                error,
                Error::WrongKeyType { store, opened: KeyType::U64 } if store == K::TYPE
            ),
            "{error:?}"
        );
        assert_eq!(error.to_string(), message);
        assert_eq!(error.to_string().lines().count(), 1);
        assert_eq!(contents(path), before, "the open changed the folder");
    }

    // With its own key type it opens, with everything.
    let store = Store::<K>::open_existing_with(path, options()).expect("open with its key type");
    assert_eq!(store.counts().log_records_applied, OPERATIONS as u64);
    check(&store, &expected, keys, &mut numbers);
    store.close().expect("close");
}

/// 400 texts, each once: the empty text, texts of one to five words, and
/// texts with letters outside ASCII.
fn text_keys() -> Vec<String> {
    const WORDS: [&str; 8] = ["", "a", "key", "Zebra", "é", "日本", "~", " "];
    let mut numbers = Numbers(SEED + 1);
    let mut keys = vec![String::new()];
    while keys.len() < KEYS {
        let words = 1 + numbers.below(5);
        let key: String = (0..words)
            .map(|_| WORDS[numbers.below(WORDS.len() as u64) as usize])
            .collect();
        if !keys.contains(&key) {
            keys.push(key);
        }
    }
    // The empty text is among the keys that are written.
    keys.swap(0, KEYS - 1);
    keys
}

/// 400 floating-point numbers, each once: both infinities, 0, and negative
/// and positive numbers from very small to very large.
fn float_keys() -> Vec<FloatKey> {
    let mut numbers = Numbers(SEED + 2);
    let mut keys = Vec::new();
    while keys.len() < KEYS - 3 {
        let digits = numbers.below(1_000_000) as f64 - 500_000.0;
        let scale = 10f64.powi(numbers.below(41) as i32 - 20);
        let key = FloatKey::new(digits * scale).expect("a number");
        if !keys.contains(&key) && key.get() != 0.0 {
            keys.push(key);
        }
    }
    for special in [0.0, f64::NEG_INFINITY, f64::INFINITY] {
        keys.push(FloatKey::new(special).expect("a number"));
    }
    keys
}

/// 400 signed whole numbers, each once: the lowest and the highest there
/// are, 0, and negative and positive numbers of every size.
fn i64_keys() -> Vec<i64> {
    let mut numbers = Numbers(SEED + 3);
    let mut keys = Vec::new();
    while keys.len() < KEYS - 3 {
        let high = numbers.below(1 << 31);
        let low = numbers.below(1 << 31);
        // Shifted right by 0 to 62 bits: numbers of every size, and the
        // sign stays.
        let key = (((high << 33) | (low << 2)) as i64) >> numbers.below(63);
        if !keys.contains(&key) && key != 0 {
            keys.push(key);
        }
    }
    keys.extend([0, i64::MIN, i64::MAX]);
    keys
}

#[test]
fn a_store_of_text_keys_is_the_sorted_map_and_is_refused_as_one_of_u64_keys() {
    let keys = text_keys();
    assert!(keys[KEYS / 8..].contains(&String::new()));
    a_store_of(&keys);
}

#[test]
fn a_store_of_float_keys_is_the_sorted_map_and_is_refused_as_one_of_u64_keys() {
    let keys = float_keys();
    assert!(keys.iter().any(|key| key.get() < 0.0) && keys.iter().any(|key| key.get() > 0.0));
    a_store_of(&keys);
}

#[test]
fn a_store_of_i64_keys_is_the_sorted_map_and_is_refused_as_one_of_u64_keys() {
    let keys = i64_keys();
    assert!(keys.iter().any(|&key| key < 0) && keys.iter().any(|&key| key > 0));
    a_store_of(&keys);
}
