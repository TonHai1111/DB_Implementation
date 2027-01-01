//! The check of a store's folder: a sound store has no problem, every kind
//! of damage is reported, and the check changes nothing in the folder.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use pli_engine::KeyType;
use pli_local::{check, key_type, Error, Options, Problem, Store, StoreListError};

/// A closed store with 40 keys in bucket files of 8 entries, written by
/// one open bucket: `bucket-000001` holds the keys 0 to 7, and so on.
fn closed_store(folder: &Path) {
    let options = Options {
        bucket_capacity: 8,
        max_open_buckets: 1,
        ..Options::default()
    };
    let store = Store::open_with(folder, options).expect("open the store");
    for key in 0..40u64 {
        store
            .put(key, format!("value {key}").as_bytes())
            .expect("put");
    }
    store.close().expect("close");
}

/// The name and the bytes of every file in the folder.
fn contents(folder: &Path) -> BTreeMap<String, Vec<u8>> {
    fs::read_dir(folder)
        .expect("read the folder")
        .map(|entry| entry.expect("a folder entry"))
        .map(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            (name, fs::read(entry.path()).expect("read a file"))
        })
        .collect()
}

fn file(name: &str) -> String {
    name.to_string()
}

#[test]
fn a_sound_store_has_no_problem_closed_or_dropped() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    closed_store(folder.path());
    assert_eq!(check(folder.path()).expect("check"), []);

    // More writes, and no close: bucket files the list does not name, and
    // a log with records.
    let options = Options {
        bucket_capacity: 8,
        ..Options::default()
    };
    let store = Store::open_with(folder.path(), options).expect("open the store");
    for key in 100..120u64 {
        store.put(key, b"more").expect("put");
    }
    store.delete(3).expect("delete");
    drop(store);
    let before = contents(folder.path());
    assert_eq!(check(folder.path()).expect("check"), []);
    assert_eq!(contents(folder.path()), before);

    // The store opens after the check, with everything.
    let store = Store::<u64>::open(folder.path()).expect("open the store");
    assert_eq!(store.get(&119).expect("get"), Some(b"more".to_vec()));
    assert_eq!(store.get(&3).expect("get"), None);
}

#[test]
fn every_kind_of_damage_is_reported_and_nothing_is_changed() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    closed_store(folder.path());
    let path = |name: &str| folder.path().join(name);

    // One changed byte in the first bucket file: the last byte of its last
    // value, which is the byte before the four of the checksum.
    let mut bytes = fs::read(path("bucket-000001")).expect("read");
    let last_of_value = bytes.len() - 5;
    bytes[last_of_value] ^= 0x40;
    fs::write(path("bucket-000001"), bytes).expect("write");
    // The second is cut short.
    let bytes = fs::read(path("bucket-000002")).expect("read");
    fs::write(path("bucket-000002"), &bytes[..bytes.len() - 7]).expect("write");
    // The third is gone.
    fs::remove_file(path("bucket-000003")).expect("remove");
    // The fourth holds the keys of the fifth: keys outside its range.
    fs::copy(path("bucket-000005"), path("bucket-000004")).expect("copy");
    // The log is cut inside its header.
    fs::write(path("store-log"), b"PLILOG").expect("write");

    let before = contents(folder.path());
    let problems = check(folder.path()).expect("check");
    assert_eq!(
        problems,
        [
            Problem::ChecksumMismatch {
                file: file("bucket-000001")
            },
            Problem::CutShort {
                file: file("bucket-000002")
            },
            Problem::MissingBucketFile {
                file: file("bucket-000003")
            },
            Problem::KeyOutsideRange {
                file: file("bucket-000004"),
                key: file("32"),
                low: file("24"),
                high: file("31"),
            },
            Problem::DamagedLogEnd {
                file: file("store-log"),
                good_bytes: 0
            },
        ]
    );
    for problem in &problems {
        assert!(!problem.to_string().contains('\n'));
    }
    assert_eq!(contents(folder.path()), before);
}

#[test]
fn a_damaged_list_is_reported() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    closed_store(folder.path());
    let list = folder.path().join("store-list");
    let mut bytes = fs::read(&list).expect("read the list");
    // The last byte of the highest key of the last bucket file: after it
    // come the number of open buckets, 8 bytes, and the checksum, 4 bytes.
    // The store has one open bucket, so the list has no start.
    let last_of_a_key = bytes.len() - 4 - 8 - 1;
    bytes[last_of_a_key] ^= 0x01;
    fs::write(&list, &bytes).expect("write the list");
    assert_eq!(
        check(folder.path()).expect("check"),
        [Problem::ChecksumMismatch {
            file: file("store-list")
        }]
    );
    fs::write(&list, &bytes[..bytes.len() / 2]).expect("write the list");
    assert_eq!(
        check(folder.path()).expect("check"),
        [Problem::CutShort {
            file: file("store-list")
        }]
    );
}

#[test]
fn a_folder_with_no_store_and_a_store_in_use_are_errors() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    assert!(matches!(check(folder.path()), Err(Error::NoStore)));
    let missing = folder.path().join("none");
    assert!(matches!(check(&missing), Err(Error::NoStore)));
    assert!(!missing.exists());
    assert!(contents(folder.path()).is_empty());

    let store = Store::<u64>::open(folder.path()).expect("open the store");
    assert!(matches!(check(folder.path()), Err(Error::InUse)));
    store.close().expect("close");
    assert_eq!(check(folder.path()).expect("check"), []);
}

#[test]
fn a_closed_store_whose_list_is_missing_is_not_sound() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    closed_store(folder.path());
    fs::remove_file(folder.path().join("store-list")).expect("remove the list");
    let before = contents(folder.path());
    // The log is still there: only the list is gone.
    assert!(before.contains_key("store-log"));
    let problems = check(folder.path()).expect("check");
    assert_eq!(problems, [Problem::MissingList]);
    assert!(problems[0].to_string().starts_with("store-list: "));
    assert_eq!(contents(folder.path()), before);
}

#[test]
fn a_list_of_another_key_type_is_reported_and_the_store_does_not_open() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    closed_store(folder.path());
    let list = folder.path().join("store-list");
    let mut bytes = fs::read(&list).expect("read the list");
    // The byte after the marker and the version is the key type. With the
    // tag of `i64` and a checksum that matches, the list is whole.
    assert_eq!(bytes[12], KeyType::U64.tag());
    bytes[12] = KeyType::I64.tag();
    let content = bytes.len() - 4;
    let checksum = pli_engine::crc32(&bytes[..content]);
    bytes[content..].copy_from_slice(&checksum.to_le_bytes());
    fs::write(&list, &bytes).expect("write the list");
    let before = contents(folder.path());

    // The check takes the key type of the store from the list, so it reads
    // the folder as a store of `i64` keys: the list is whole, and every
    // bucket file and the log are of another key type than the list names.
    assert_eq!(key_type(folder.path()).expect("key type"), KeyType::I64);
    let mut expected = Vec::new();
    for name in before.keys().filter(|name| name.starts_with("bucket-")) {
        expected.push(Problem::Unusable {
            file: name.clone(),
            reason: "the bucket file holds keys of the type u64, \
                     and keys of the type i64 were expected"
                .to_string(),
        });
    }
    assert!(expected.len() > 1, "{expected:?}");
    expected.push(Problem::Unusable {
        file: file("store-log"),
        reason: "the log file holds keys of the type u64, \
                 and keys of the type i64 were expected"
            .to_string(),
    });
    assert_eq!(check(folder.path()).expect("check"), expected);
    assert_eq!(contents(folder.path()), before);
    let reason = "the list holds keys of the type i64, and keys of the type u64 were expected";
    for opened in [
        Store::<u64>::open(folder.path()),
        Store::open_existing(folder.path()),
    ] {
        let Err(error) = opened else {
            panic!("the store opened with a list of i64 keys");
        };
        assert!(
            matches!(
                error,
                Error::StoreList(StoreListError::WrongKeyType {
                    file: KeyType::I64,
                    expected: KeyType::U64,
                })
            ),
            "{error:?}"
        );
        assert!(error.to_string().ends_with(reason), "{error}");
    }
    assert_eq!(contents(folder.path()), before);
}
