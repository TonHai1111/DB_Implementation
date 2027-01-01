//! The bucket file as a store will use it: write a full bucket into a
//! folder, read it back, and refuse a file that was damaged on disk. This is
//! done for each of the four key types, and a file of one key type is not
//! read as a file of another.

use std::fs;

use pli_engine::{
    read_bucket_file, write_bucket_file, Bucket, BucketFileError, FloatKey, Key, KeyType,
};

/// Numbers from a fixed seed: the same in every run and on every machine.
struct Seeded(u64);

impl Seeded {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 11
    }
}

/// The entries of a bucket: key, sequence number, and the value of a put or
/// `None` for a delete.
type Entries<K> = Vec<(K, u64, Option<Vec<u8>>)>;

/// Writes a bucket of 200 entries from the seed, puts and deletes, with the
/// keys `key_of` makes of the seeded numbers; reads it back and compares
/// every entry; then damages the file on disk and checks that it is refused.
fn written_read_back_and_refused_once_damaged<K: Key>(seed: u64, key_of: fn(u64) -> K) {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("bucket-000001");

    let mut numbers = Seeded(seed);
    let mut entries: Entries<K> = Vec::new();
    let mut bucket = Bucket::new(200);
    for sequence in 1..=200u64 {
        // Few different keys, so that keys come again.
        let key = key_of(numbers.next() % 60);
        if numbers.next() % 4 == 0 {
            bucket.delete(key.clone(), sequence).expect("room");
            entries.push((key, sequence, None));
        } else {
            let value = vec![(sequence % 251) as u8; (numbers.next() % 40) as usize];
            bucket.insert(key.clone(), sequence, &value).expect("room");
            entries.push((key, sequence, Some(value)));
        }
    }
    assert!(bucket.is_full());
    assert!(entries.iter().any(|(_, _, value)| value.is_none()));

    write_bucket_file(&path, &bucket).expect("the file is written");
    let whole = fs::read(&path).expect("the file is there");
    // The format version, 3, and after it the key type of the file.
    assert_eq!(whole[8..12], [3, 0, 0, 0]);
    assert_eq!(whole[12], K::TYPE.tag());

    let read: Bucket<K> = read_bucket_file(&path).expect("the file is read");
    assert_eq!(read.len(), 200);
    for (after, (key, sequence, value)) in read.entries().iter().zip(&entries) {
        assert_eq!(after.key(), key);
        assert_eq!(after.sequence(), *sequence);
        assert_eq!(after.value(), value.as_deref());
    }
    assert_eq!(read.entries(), bucket.entries());
    assert_eq!(read.interval(), bucket.interval());
    for (key, _, _) in &entries {
        assert_eq!(read.get(key), bucket.get(key));
    }

    // Damage on disk: one byte changed, at several places of the file.
    for position in [13, whole.len() / 3, whole.len() / 2, whole.len() - 1] {
        let mut damaged = whole.clone();
        damaged[position] ^= 0x40;
        fs::write(&path, &damaged).expect("the file is damaged");
        assert!(
            read_bucket_file::<K>(&path).is_err(),
            "{}, byte {position} changed",
            K::TYPE.name()
        );
    }

    // Damage on disk: the end of the file is lost.
    for lost in [1, 10, whole.len() / 2] {
        fs::write(&path, &whole[..whole.len() - lost]).expect("the file is cut");
        assert!(matches!(
            read_bucket_file::<K>(&path),
            Err(BucketFileError::Truncated)
        ));
    }

    // The whole file again is read as before.
    fs::write(&path, &whole).expect("the file is restored");
    let again: Bucket<K> = read_bucket_file(&path).expect("the file is read");
    assert_eq!(again.entries(), bucket.entries());
}

#[test]
fn a_bucket_of_u64_keys_from_a_seed_is_written_read_back_and_refused_once_damaged() {
    written_read_back_and_refused_once_damaged::<u64>(1, |number| number << 40);
}

#[test]
fn a_bucket_of_i64_keys_is_written_read_back_and_refused_once_damaged() {
    // Keys below and above zero.
    written_read_back_and_refused_once_damaged::<i64>(2, |number| (number as i64 - 30) << 40);
}

#[test]
fn a_bucket_of_float_keys_is_written_read_back_and_refused_once_damaged() {
    written_read_back_and_refused_once_damaged::<FloatKey>(3, |number| {
        FloatKey::new((number as f64 - 30.0) / 8.0).expect("a number")
    });
}

#[test]
fn a_bucket_of_text_keys_is_written_read_back_and_refused_once_damaged() {
    // Keys of several lengths, the empty text among them, with letters of
    // more than one byte.
    written_read_back_and_refused_once_damaged::<String>(4, |number| {
        "ключ".repeat((number % 5) as usize) + &"k".repeat((number / 5) as usize)
    });
}

#[test]
fn a_file_of_text_keys_is_not_read_as_a_file_of_u64_keys() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("bucket-000001");

    let mut bucket = Bucket::new(3);
    bucket.insert("one".to_string(), 1, b"1").expect("room");
    bucket.insert("two".to_string(), 2, b"2").expect("room");
    bucket.delete("one".to_string(), 3).expect("room");
    write_bucket_file(&path, &bucket).expect("the file is written");

    let error = read_bucket_file::<u64>(&path).expect_err("the file holds text keys");
    assert!(matches!(
        error,
        BucketFileError::WrongKeyType {
            file: KeyType::Text,
            expected: KeyType::U64,
        }
    ));
    assert_eq!(
        error.to_string(),
        "the bucket file holds keys of the type text, and keys of the type u64 were expected"
    );
    // As the other number types it is refused too, and as text it is read.
    assert!(matches!(
        read_bucket_file::<i64>(&path),
        Err(BucketFileError::WrongKeyType {
            file: KeyType::Text,
            expected: KeyType::I64,
        })
    ));
    assert!(matches!(
        read_bucket_file::<FloatKey>(&path),
        Err(BucketFileError::WrongKeyType {
            file: KeyType::Text,
            expected: KeyType::Float,
        })
    ));
    let read: Bucket<String> = read_bucket_file(&path).expect("the file is read");
    assert_eq!(read.entries(), bucket.entries());
}

#[test]
fn a_bucket_is_written_read_back_and_refused_once_damaged() {
    let folder = tempfile::tempdir().expect("a temporary folder");
    let path = folder.path().join("bucket-000001");

    let mut bucket = Bucket::new(100);
    for sequence in 1..=100u64 {
        let key = (sequence * 37) % 50;
        let value = format!("value {sequence} of key {key}");
        bucket
            .insert(key, sequence, value.as_bytes())
            .expect("room");
    }
    assert!(bucket.is_full());

    write_bucket_file(&path, &bucket).expect("the file is written");
    let files: Vec<_> = fs::read_dir(folder.path())
        .expect("the folder is there")
        .collect();
    assert_eq!(files.len(), 1);

    let read: Bucket = read_bucket_file(&path).expect("the file is read");
    assert_eq!(read.len(), 100);
    for (after, before) in read.entries().iter().zip(bucket.entries()) {
        assert_eq!(after.key(), before.key());
        assert_eq!(after.sequence(), before.sequence());
        assert_eq!(after.value(), before.value());
    }
    assert_eq!(read.interval(), bucket.interval());
    for key in 0..50 {
        assert_eq!(read.get(&key), bucket.get(&key));
    }

    // Damage on disk: one byte in the middle of the file is changed.
    let whole = fs::read(&path).expect("the file is there");
    let mut damaged = whole.clone();
    let middle = damaged.len() / 2;
    damaged[middle] ^= 0x40;
    fs::write(&path, &damaged).expect("the file is damaged");
    assert!(read_bucket_file::<u64>(&path).is_err());

    // Damage on disk: the end of the file is lost.
    fs::write(&path, &whole[..whole.len() - 10]).expect("the file is cut");
    assert!(matches!(
        read_bucket_file::<u64>(&path),
        Err(BucketFileError::Truncated)
    ));

    // The whole file again is read as before.
    fs::write(&path, &whole).expect("the file is restored");
    let again: Bucket = read_bucket_file(&path).expect("the file is read");
    assert_eq!(again.entries(), bucket.entries());
}
