//! The bucket file as a store will use it: write a full bucket into a
//! folder, read it back, and refuse a file that was damaged on disk.

use std::fs;

use pli_engine::{read_bucket_file, write_bucket_file, Bucket, BucketFileError};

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

    let read = read_bucket_file(&path).expect("the file is read");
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
    assert!(read_bucket_file(&path).is_err());

    // Damage on disk: the end of the file is lost.
    fs::write(&path, &whole[..whole.len() - 10]).expect("the file is cut");
    assert!(matches!(
        read_bucket_file(&path),
        Err(BucketFileError::Truncated)
    ));

    // The whole file again is read as before.
    fs::write(&path, &whole).expect("the file is restored");
    let again = read_bucket_file(&path).expect("the file is read");
    assert_eq!(again.entries(), bucket.entries());
}
