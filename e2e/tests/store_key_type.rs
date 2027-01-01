//! The portable store and a bucket file of another key type: a store is
//! written and closed, and one of the bucket files its list names is
//! replaced with a sound bucket file of text keys. The store holds `u64`
//! keys only, so `Store::open` and `Store::open_existing` refuse the folder
//! with an error that names the file, `check` reports the file, and the
//! folder is left as it was.

use std::fs;
use std::path::Path;

use pli_engine::{write_bucket_file, Bucket, BucketFileError, KeyType};
use pli_local::{check, Error, Options, Problem, Store};

/// Small, so that a few hundred keys fill many bucket files.
const BUCKET_CAPACITY: usize = 16;
const KEYS: u64 = 300;

/// What the engine says of a file of text keys read as one of `u64` keys.
const REASON: &str =
    "the bucket file holds keys of the type text, and keys of the type u64 were expected";

fn options() -> Options {
    Options {
        bucket_capacity: BUCKET_CAPACITY,
        ..Options::default()
    }
}

/// The name and the bytes of every file in the folder, sorted by name.
fn contents(folder: &Path) -> Vec<(String, Vec<u8>)> {
    let mut files: Vec<(String, Vec<u8>)> = fs::read_dir(folder)
        .expect("the folder is read")
        .map(|entry| {
            let entry = entry.expect("an entry of the folder");
            let name = entry.file_name().to_string_lossy().into_owned();
            (name, fs::read(entry.path()).expect("the file is read"))
        })
        .collect();
    files.sort();
    files
}

/// The error of a store that must not open.
fn refused(opened: Result<Store, Error>) -> Error {
    match opened {
        Ok(_) => panic!("the store opened with a bucket file of text keys"),
        Err(error) => error,
    }
}

/// Checks that the error is the one of the bucket file `name` of text keys.
fn assert_names_the_file(error: &Error, name: &str) {
    assert!(
        matches!(
            error,
            Error::UnusableBucketFile {
                name: file,
                error: BucketFileError::WrongKeyType {
                    file: KeyType::Text,
                    expected: KeyType::U64,
                },
            } if file == name
        ),
        "{error}"
    );
    assert_eq!(
        error.to_string(),
        format!("the bucket file {name} cannot be used: {REASON}")
    );
}

#[test]
fn a_store_with_a_bucket_file_of_text_keys_is_refused_and_left_as_it_was() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let store = Store::open_with(folder.path(), options()).expect("open");
    for position in 0..KEYS {
        // A fixed order that is not sorted: 7 shares no factor with 300.
        let key = (position * 7 + 3) % KEYS;
        let value = format!("value of {key}");
        store.put(key, value.as_bytes()).expect("put");
    }
    store.close().expect("close");
    assert_eq!(check(folder.path()).expect("check"), []);

    // A bucket file the list names, in the middle of the store.
    let buckets: Vec<String> = contents(folder.path())
        .into_iter()
        .map(|(name, _)| name)
        .filter(|name| name.starts_with("bucket-"))
        .collect();
    assert!(buckets.len() > 2, "{buckets:?}");
    let name = &buckets[buckets.len() / 2];

    // A sound file of version 3 in its place, with keys of text.
    let path = folder.path().join(name);
    fs::remove_file(&path).expect("remove the bucket file");
    let mut bucket = Bucket::new(2);
    bucket.insert("ten".to_string(), 1, b"v10").expect("room");
    bucket.delete("twenty".to_string(), 2).expect("room");
    write_bucket_file(&path, &bucket).expect("write the bucket file");
    let before = contents(folder.path());

    assert_names_the_file(&refused(Store::open(folder.path())), name);
    assert_names_the_file(&refused(Store::open_with(folder.path(), options())), name);
    assert_names_the_file(&refused(Store::open_existing(folder.path())), name);
    assert_eq!(contents(folder.path()), before, "open changed the folder");

    let problems = check(folder.path()).expect("check");
    assert_eq!(
        problems,
        [Problem::Unusable {
            file: name.clone(),
            reason: REASON.to_string(),
        }]
    );
    assert_eq!(problems[0].to_string(), format!("{name}: {REASON}"));
    assert_eq!(contents(folder.path()), before, "check changed the folder");
}
