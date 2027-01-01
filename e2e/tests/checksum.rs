//! The checksum of the store's files: the CRC-32 of zip and PNG.
//!
//! The engine computes it 8 bytes in one step, with tables. This test has a
//! CRC-32 of its own, computed one bit at a time, and checks the files of
//! real stores with it: the kept stores under `e2e/tests/data/`, two of which were
//! written before the engine had tables, and a store written now. A bucket
//! file and the file `store-list` end with the checksum of all the bytes
//! before it, four bytes, a `u32` in little-endian byte order.
//!
//! The kept stores are read in place and never written.

use std::fs;
use std::path::{Path, PathBuf};

use pli_local::{check, Options, Problem, Store};

/// Small, so that a few thousand keys fill many bucket files.
const BUCKET_CAPACITY: usize = 64;

const KEYS: u64 = 3_000;

/// The lengths of the values, the empty value among them: shorter than one
/// step of 8 bytes, one step, and longer.
const VALUE_LENGTHS: [usize; 8] = [0, 1, 5, 8, 13, 64, 100, 257];

/// The CRC-32 of zip and PNG, polynomial `0xEDB88320`, reflected, computed
/// one bit at a time. It shares nothing with the engine.
fn crc32_bit_by_bit(bytes: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0xEDB8_8320
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

/// The folder of the kept stores in the repository.
fn data_folder() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("data")
}

/// The names in a folder, sorted.
fn names(folder: &Path) -> Vec<String> {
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

/// The bucket files of a store folder, sorted by name. A temporary file,
/// with `.tmp` at its end, is not one.
fn bucket_files(folder: &Path) -> Vec<String> {
    names(folder)
        .into_iter()
        .filter(|name| name.starts_with("bucket-") && !name.ends_with(".tmp"))
        .collect()
}

/// Checks one file: its last four bytes, as a little-endian `u32`, equal
/// the test's CRC-32 of the bytes before them and the engine's.
fn assert_checksum(path: &Path) {
    let bytes = fs::read(path).expect("the file is read");
    assert!(bytes.len() > 4, "{} is too short", path.display());
    let (content, stored) = bytes.split_at(bytes.len() - 4);
    let stored = u32::from_le_bytes(stored.try_into().expect("four bytes"));
    assert_eq!(
        stored,
        crc32_bit_by_bit(content),
        "{}: the checksum in the file is not the CRC-32 computed bit by bit",
        path.display()
    );
    assert_eq!(
        stored,
        pli_engine::crc32(content),
        "{}: the checksum in the file is not the one of the engine",
        path.display()
    );
}

/// Checks every bucket file and the file `store-list` of a store folder,
/// and returns how many bucket files there were.
fn assert_checksums_of_store(folder: &Path) -> usize {
    let buckets = bucket_files(folder);
    for name in &buckets {
        assert_checksum(&folder.join(name));
    }
    assert_checksum(&folder.join("store-list"));
    buckets.len()
}

/// The keys in a mixed order, all different: the multiplier is odd.
fn key_at(index: u64) -> u64 {
    index.wrapping_mul(0x9E37_79B9_7F4A_7C15)
}

/// The value of the key at `index`: its length goes through
/// `VALUE_LENGTHS`, and its bytes depend on the index.
fn value_at(index: u64) -> Vec<u8> {
    let length = VALUE_LENGTHS[(index % VALUE_LENGTHS.len() as u64) as usize];
    (0..length as u64)
        .map(|position| (index.wrapping_mul(31).wrapping_add(position) % 251) as u8)
        .collect()
}

/// The position of a byte of a value in the middle of a bucket file of
/// version 3 with `u64` keys: the byte at the middle when that is inside a value, and the
/// first byte of the next value that is not empty otherwise. A changed byte
/// of a value leaves the file whole, so only its checksum can tell.
fn value_byte_in_the_middle(bytes: &[u8]) -> usize {
    let u64_at = |at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().expect("8 bytes"));
    assert_eq!(&bytes[..8], b"PLIBUCKT");
    assert_eq!(u32::from_le_bytes(bytes[8..12].try_into().unwrap()), 3);
    assert_eq!(bytes[12], 1, "the key type is u64");
    let count = u64_at(13);
    let middle = bytes.len() / 2;
    // After the marker, the version, the key type and the count of entries.
    let mut at = 21;
    for _ in 0..count {
        // The key, the sequence number and the kind: 0 is a put.
        let kind = bytes[at + 16];
        at += 17;
        assert_eq!(kind, 0, "the store was given puts only");
        let length = usize::try_from(u64_at(at)).expect("a length");
        at += 8;
        if length > 0 && at + length > middle {
            return middle.max(at);
        }
        at += length;
    }
    panic!("no value at or after the middle of the bucket file");
}

#[test]
fn the_files_of_the_kept_stores_hold_the_crc_32_computed_bit_by_bit() {
    let stores: Vec<String> = names(&data_folder())
        .into_iter()
        .filter(|name| data_folder().join(name).is_dir())
        .collect();
    assert!(
        stores.len() >= 5,
        "the kept stores are there, found {stores:?}"
    );
    // The one with bucket files of version 3 is among them, the one with a
    // log of version 2, and the one with a list of version 3.
    assert!(
        stores.contains(&"store-bucket-3-list-2-log-1".to_string()),
        "found {stores:?}"
    );
    assert!(
        stores.contains(&"store-bucket-3-list-2-log-2".to_string()),
        "found {stores:?}"
    );
    assert!(
        stores.contains(&"store-bucket-3-list-3-log-2".to_string()),
        "found {stores:?}"
    );
    for store in stores {
        let folder = data_folder().join(&store);
        let buckets = assert_checksums_of_store(&folder);
        assert!(buckets >= 1, "{store} has bucket files");
    }
}

#[test]
fn the_files_of_a_store_written_now_hold_the_crc_32_computed_bit_by_bit() {
    let temporary = tempfile::tempdir().expect("a temporary folder");
    let folder = temporary.path().join("store");
    let options = Options {
        bucket_capacity: BUCKET_CAPACITY,
        ..Options::default()
    };
    let store = Store::open_with(&folder, options).expect("open the store");
    for index in 0..KEYS {
        store
            .put(key_at(index), &value_at(index))
            .expect("put a key");
    }
    store.close().expect("the store closes");

    let buckets = assert_checksums_of_store(&folder);
    assert!(
        buckets >= (KEYS as usize) / BUCKET_CAPACITY,
        "every entry is in a bucket file, found {buckets} files"
    );
    assert_eq!(check(&folder).expect("the folder is checked"), Vec::new());

    // One changed byte in the middle of one bucket file.
    let file = bucket_files(&folder)[buckets / 2].clone();
    let path = folder.join(&file);
    let mut bytes = fs::read(&path).expect("read the bucket file");
    let position = value_byte_in_the_middle(&bytes);
    bytes[position] ^= 0x01;
    fs::write(&path, bytes).expect("write the bucket file");

    assert_eq!(
        check(&folder).expect("the folder is checked"),
        [Problem::ChecksumMismatch { file }]
    );
}
