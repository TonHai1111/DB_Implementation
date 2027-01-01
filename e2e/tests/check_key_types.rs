//! The check of a folder, for a store of text keys and one of
//! floating-point keys. Each store is made through `Store`, with a small
//! bucket capacity, so its keys fill several bucket files, and is closed.
//!
//! For each, `key_type` gives the key type of the store and `check` finds no
//! problem. Then one byte of a bucket file is changed, and `check` reports
//! the checksum of that file. Then another bucket file is replaced with a
//! sound one, written with `pli_engine::write_bucket_file`, that holds a key
//! outside the range the list gives for the file, and `check` reports that
//! key, as text, and the range, next to the first problem. Neither function
//! changes a file of the folder.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use pli_engine::{read_bucket_file, write_bucket_file, Bucket};
use pli_local::{check, key_type, FloatKey, Key, KeyType, Options, Problem, Store};

/// Small, so that a few hundred keys fill many bucket files.
const BUCKET_CAPACITY: usize = 16;
const KEYS: u64 = 300;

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

/// Makes a store of `K` keys, checks it sound, damages two of its bucket
/// files and checks what `check` reports. `make_key` gives the key of a
/// number, a higher key for a higher number, and `outside` is a key above
/// every key of the store.
fn the_check_of_a_store<K: Key>(make_key: impl Fn(u64) -> K, outside: K) {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let options = Options {
        bucket_capacity: BUCKET_CAPACITY,
        max_open_buckets: 4,
        ..Options::default()
    };
    let store = Store::<K>::open_with(folder.path(), options).expect("open");
    for position in 0..KEYS {
        // A fixed order that is not sorted: 7 shares no factor with 300.
        let number = (position * 7 + 3) % KEYS;
        let value = format!("value of {number}");
        store.put(make_key(number), value.as_bytes()).expect("put");
    }
    store.close().expect("close");

    let sound = contents(folder.path());
    let buckets: Vec<&String> = sound
        .keys()
        .filter(|name| name.starts_with("bucket-"))
        .collect();
    assert!(buckets.len() > 4, "several bucket files: {buckets:?}");

    // The key type of the store, and a sound store.
    assert_eq!(key_type(folder.path()).expect("the key type"), K::TYPE);
    assert_eq!(check(folder.path()).expect("check"), []);
    assert_eq!(contents(folder.path()), sound, "the folder was changed");

    // One byte of a bucket file is changed: the last byte before the four
    // of the checksum.
    let changed = buckets[1];
    let mut bytes = sound[changed].clone();
    let at = bytes.len() - 5;
    bytes[at] ^= 0x20;
    fs::write(folder.path().join(changed), bytes).expect("write the changed file");
    assert_eq!(
        check(folder.path()).expect("check"),
        [Problem::ChecksumMismatch {
            file: changed.clone()
        }]
    );

    // In the place of another bucket file, a sound one with the entries of
    // that file and one more, whose key is outside the range of the file.
    let replaced = buckets[buckets.len() - 2];
    let path = folder.path().join(replaced);
    let whole = read_bucket_file::<K>(&path).expect("read the bucket file");
    let low = whole.entries().iter().map(|entry| entry.key()).min();
    let high = whole.entries().iter().map(|entry| entry.key()).max();
    let (low, high) = (low.expect("a key"), high.expect("a key"));
    assert!(&outside > high, "the key is above the range of the file");
    let mut bucket = Bucket::<K>::new(whole.entries().len() + 1);
    for (at, entry) in whole.entries().iter().enumerate() {
        let sequence = at as u64 + 1;
        bucket
            .insert(entry.key().clone(), sequence, b"again")
            .expect("room");
    }
    bucket
        .insert(outside.clone(), KEYS + 1_000, b"outside")
        .expect("room");
    fs::remove_file(&path).expect("remove the bucket file");
    write_bucket_file(&path, &bucket).expect("write the bucket file");
    let before = contents(folder.path());

    let problems = check(folder.path()).expect("check");
    assert_eq!(
        problems,
        [
            Problem::ChecksumMismatch {
                file: changed.clone()
            },
            Problem::KeyOutsideRange {
                file: replaced.clone(),
                key: outside.to_text(),
                low: low.to_text(),
                high: high.to_text(),
            },
        ]
    );
    let line = problems[1].to_string();
    assert!(line.starts_with(&format!("{replaced}: ")), "{line}");
    assert!(
        line.contains(&format!("the key {} is outside", outside.to_text())),
        "{line}"
    );
    assert_eq!(key_type(folder.path()).expect("the key type"), K::TYPE);
    assert_eq!(contents(folder.path()), before, "the folder was changed");
}

#[test]
fn a_store_of_text_keys_is_checked() {
    assert_eq!(<String as Key>::TYPE, KeyType::Text);
    the_check_of_a_store(|number| format!("key-{number:05}"), "zebra".to_string());
}

#[test]
fn a_store_of_floating_point_keys_is_checked() {
    assert_eq!(<FloatKey as Key>::TYPE, KeyType::Float);
    let key = |number: f64| FloatKey::new(number).expect("a number");
    // Keys from -75.0 to 74.5, half a step apart.
    the_check_of_a_store(|number| key(number as f64 / 2.0 - 75.0), key(1e9));
}
